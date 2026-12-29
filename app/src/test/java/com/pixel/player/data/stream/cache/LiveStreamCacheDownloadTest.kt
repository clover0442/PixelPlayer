package com.pixel.player.data.stream.cache

import com.google.common.truth.Truth.assertThat
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.asResponseBody
import okhttp3.ResponseBody.Companion.toResponseBody
import okio.Buffer
import okio.Source
import okio.Timeout
import okio.buffer
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.io.TempDir
import java.io.File
import java.io.IOException

class LiveStreamCacheDownloadTest {

    @TempDir
    lateinit var tempDir: File

    private val payload = ByteArray(256 * 1024) { (it * 31 % 251).toByte() }

    private fun newStore() = StreamCacheStore(
        directory = tempDir.resolve("live-cache"),
        usableBytes = { 10L * 1024L * 1024L * 1024L },
    )

    private fun clientWith(handler: (Request) -> Response): OkHttpClient =
        OkHttpClient.Builder()
            .followRedirects(false)
            .followSslRedirects(false)
            .addInterceptor { chain -> handler(chain.request()) }
            .build()

    private fun responseFor(
        request: Request,
        code: Int = 200,
        body: okhttp3.ResponseBody = payload.toResponseBody("audio/flac".toMediaType()),
        contentType: String = "audio/flac",
    ): Response = Response.Builder()
        .request(request)
        .protocol(Protocol.HTTP_1_1)
        .code(code)
        .message("Status $code")
        .header("Content-Type", contentType)
        .body(body)
        .build()

    @Test
    fun `concurrent tail reader receives exact audio while full file commits to cache`() = runBlocking {
        val store = newStore()
        // Trickle response in small chunks so the reader genuinely tails the growing .part file.
        val slowSource = object : Source {
            private var offset = 0
            override fun read(sink: Buffer, byteCount: Long): Long {
                if (offset >= payload.size) return -1L
                val n = minOf(8 * 1024, payload.size - offset, byteCount.toInt())
                sink.write(payload, offset, n)
                offset += n
                Thread.sleep(2)
                return n.toLong()
            }
            override fun timeout(): Timeout = Timeout.NONE
            override fun close() = Unit
        }
        val client = clientWith { req ->
            responseFor(req, body = slowSource.buffer().asResponseBody("audio/flac".toMediaType(), payload.size.toLong()))
        }

        val download = LiveStreamCacheDownload(
            canonicalSourceUri = "navidrome://acc/song1",
            variant = StreamCacheStore.VARIANT_ORIGINAL,
            url = "https://music.example/stream?id=song1",
            headers = emptyMap(),
            allowedHostSuffixes = setOf("music.example"),
            client = client,
            store = store,
            maxSizeBytesProvider = { 10L * 1024L * 1024L },
            protectedKeysProvider = { emptySet() },
            onFinished = {},
            onReaderCountChanged = { _, _ -> },
        )
        download.start(this)

        val start = download.awaitHeaders()
        assertThat(start).isInstanceOf(LiveStreamStart.Ready::class.java)

        val readerJob = async(Dispatchers.IO) {
            download.openInputStream(0L).use { it.readBytes() }
        }
        val suffixReaderJob = async(Dispatchers.IO) {
            download.openInputStream(100_000L).use { it.readBytes() }
        }

        val readWhole = readerJob.await()
        val readSuffix = suffixReaderJob.await()
        val outcome = download.awaitCompletion()

        assertThat(readWhole).isEqualTo(payload)
        assertThat(readSuffix).isEqualTo(payload.copyOfRange(100_000, payload.size))
        assertThat(outcome).isInstanceOf(LiveStreamOutcome.Completed::class.java)
        val cached = store.get("navidrome://acc/song1")
        assertThat(cached).isNotNull()
        assertThat(cached!!.file.readBytes()).isEqualTo(payload)
    }

    @Test
    fun `broken upstream mid-stream fails reader and deletes part file without committing`() = runBlocking {
        val store = newStore()
        val failingSource = object : Source {
            private var sent = false
            override fun read(sink: Buffer, byteCount: Long): Long {
                if (!sent) {
                    sent = true
                    sink.write(payload, 0, 16 * 1024)
                    return 16L * 1024L
                }
                throw IOException("Tunnel dropout")
            }
            override fun timeout(): Timeout = Timeout.NONE
            override fun close() = Unit
        }
        val client = clientWith { req ->
            responseFor(req, body = failingSource.buffer().asResponseBody("audio/mpeg".toMediaType(), payload.size.toLong()))
        }

        val download = LiveStreamCacheDownload(
            canonicalSourceUri = "jellyfin://item-broken",
            variant = StreamCacheStore.VARIANT_ORIGINAL,
            url = "https://jellyfin.example/Audio/item-broken/stream",
            headers = emptyMap(),
            allowedHostSuffixes = setOf("jellyfin.example"),
            client = client,
            store = store,
            maxSizeBytesProvider = { 10L * 1024L * 1024L },
            protectedKeysProvider = { emptySet() },
            onFinished = {},
            onReaderCountChanged = { _, _ -> },
        )
        download.start(this)

        assertThat(download.awaitHeaders()).isInstanceOf(LiveStreamStart.Ready::class.java)
        assertThrows<IOException> {
            val ignored = download.openInputStream(0L).use { it.readBytes() }
            assertThat(ignored).isEmpty()
        }

        assertThat(download.awaitCompletion()).isInstanceOf(LiveStreamOutcome.RetryableFailure::class.java)
        assertThat(store.get("jellyfin://item-broken")).isNull()
        assertThat(tempDir.resolve("live-cache").listFiles().orEmpty().filter { it.name.endsWith(".part") }).isEmpty()
    }

    @Test
    fun `reports HTTP errors, non-audio types, and oversized files cleanly`() = runBlocking {
        val store = newStore()

        suspend fun runCase(maxBytes: Long = 10L * 1024L * 1024L, handler: (Request) -> Response): LiveStreamStart {
            val dl = LiveStreamCacheDownload(
                canonicalSourceUri = "navidrome://acc/test",
                variant = StreamCacheStore.VARIANT_ORIGINAL,
                url = "https://music.example/stream",
                headers = emptyMap(),
                allowedHostSuffixes = setOf("music.example"),
                client = clientWith(handler),
                store = store,
                maxSizeBytesProvider = { maxBytes },
                protectedKeysProvider = { emptySet() },
                onFinished = {},
                onReaderCountChanged = { _, _ -> },
            )
            dl.start(this)
            return dl.awaitHeaders().also { dl.awaitCompletion() }
        }

        assertThat(runCase { req -> responseFor(req, code = 404, body = "".toResponseBody()) })
            .isEqualTo(LiveStreamStart.UpstreamHttpError(404))
        assertThat(runCase { req -> responseFor(req, contentType = "text/xml", body = "<error/>".toResponseBody()) })
            .isInstanceOf(LiveStreamStart.UnsupportedMediaType::class.java)
        assertThat(runCase(maxBytes = 1024L) { req -> responseFor(req) })
            .isEqualTo(LiveStreamStart.NotCacheable)
        assertThat(store.stats.value.entryCount).isEqualTo(0)
    }
}
