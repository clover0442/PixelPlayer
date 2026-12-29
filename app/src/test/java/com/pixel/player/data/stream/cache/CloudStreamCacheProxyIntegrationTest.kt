package com.pixel.player.data.stream.cache

import android.net.Uri
import androidx.media3.common.C
import androidx.media3.datasource.DataSpec
import com.google.common.truth.Truth.assertThat
import com.pixel.player.data.jellyfin.JellyfinRepository
import com.pixel.player.data.navidrome.NavidromeAccountStore
import com.pixel.player.data.navidrome.NavidromeAccounts
import com.pixel.player.data.navidrome.playback.ActiveNetworkMeteredState
import com.pixel.player.data.navidrome.playback.NavidromeStreamProfileSelector
import com.pixel.player.data.offline.CloudOfflineRepository
import com.pixel.player.data.preferences.StreamCachePreferences
import com.pixel.player.data.preferences.StreamCacheSettings
import com.pixel.player.data.service.player.SafeHttpDataSource
import com.pixel.player.data.stream.CloudStreamProxy
import com.pixel.player.data.stream.CloudStreamSecurity
import dagger.Lazy
import io.mockk.coEvery
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.runBlocking
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Response
import okhttp3.ResponseBody.Companion.toResponseBody
import okio.Buffer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.File
import java.util.concurrent.atomic.AtomicInteger

class CloudStreamCacheProxyIntegrationTest {

    @TempDir
    lateinit var tempDir: File

    private val testScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val settingsFlow = MutableStateFlow(StreamCacheSettings(enabled = true, maxSizeMb = 250))
    private val songBytes = ByteArray(180_000) { (it % 251).toByte() }
    private val upstreamCalls = AtomicInteger(0)
    private var upstreamOffline = false

    private val upstreamClient = OkHttpClient.Builder()
        .addInterceptor { chain ->
            upstreamCalls.incrementAndGet()
            val req = chain.request()
            if (upstreamOffline) {
                Response.Builder()
                    .request(req)
                    .protocol(Protocol.HTTP_1_1)
                    .code(502)
                    .message("Server unreachable")
                    .body("".toResponseBody())
                    .build()
            } else {
                Response.Builder()
                    .request(req)
                    .protocol(Protocol.HTTP_1_1)
                    .code(200)
                    .message("OK")
                    .header("Content-Type", "audio/flac")
                    .header("Accept-Ranges", "bytes")
                    .body(songBytes.toResponseBody("audio/flac".toMediaType()))
                    .build()
            }
        }
        .build()

    private val playerClient = OkHttpClient()

    private var proxy: CachingTestProxy? = null

    private fun createRig(): Pair<CloudStreamCache, CachingTestProxy> {
        val store = StreamCacheStore(
            directory = tempDir.resolve("proxy-cache-${System.nanoTime()}"),
            usableBytes = { 10L * 1024L * 1024L * 1024L },
        )
        val preferences = mockk<StreamCachePreferences> {
            every { settings } returns settingsFlow
        }
        val offlineRepo = mockk<CloudOfflineRepository> {
            coEvery { resolveLocalUri(any()) } returns null
        }
        val jellyfinRepo = mockk<JellyfinRepository> {
            every { serverUrl } returns "https://music.example"
            every { getStreamUrl(any()) } answers { "https://music.example/Audio/${firstArg<String>()}/stream" }
            every { getAuthorizationHeader() } returns "MediaBrowser Token=\"test\""
        }
        val accountStore = mockk<NavidromeAccountStore> {
            every { legacyAccountId } returns null
        }
        val meteredState = mockk<ActiveNetworkMeteredState> {
            every { isMetered() } returns false
        }
        val cache = CloudStreamCache(
            store = store,
            preferences = preferences,
            offlineRepository = Lazy { offlineRepo },
            navidromeAccounts = Lazy { mockk<NavidromeAccounts>(relaxed = true) },
            navidromeAccountStore = Lazy { accountStore },
            navidromeProfileSelector = Lazy { mockk<NavidromeStreamProfileSelector>(relaxed = true) },
            jellyfinRepository = Lazy { jellyfinRepo },
            networkMeteredState = meteredState,
            baseOkHttpClient = Lazy { upstreamClient },
            coverWarmer = {},
            appScope = testScope,
            readerGraceMs = 500L,
        )
        val testProxy = CachingTestProxy(upstreamClient, cache)
        proxy = testProxy
        return cache to testProxy
    }

    @AfterEach
    fun tearDown() {
        proxy?.stop()
        testScope.cancel()
    }

    @Test
    fun `first play caches full track on disk and later seeks work completely offline`() = runBlocking {
        val (cache, testProxy) = createRig()
        check(testProxy.ensureReady())
        val url = checkNotNull(testProxy.getProxyUrl("track1"))

        val firstRead = readAsPlayer(testProxy, url)
        assertThat(firstRead.length).isEqualTo(songBytes.size.toLong())
        assertThat(firstRead.data).isEqualTo(songBytes)
        assertThat(upstreamCalls.get()).isEqualTo(1)

        // Wait briefly for commit to finish if reader completed right at EOF.
        var cached = cache.getCachedFile("jellyfin://track1")
        repeat(50) {
            if (cached != null) return@repeat
            kotlinx.coroutines.delay(20)
            cached = cache.getCachedFile("jellyfin://track1")
        }
        assertThat(cached).isNotNull()
        assertThat(cached!!.file.readBytes()).isEqualTo(songBytes)

        // Simulate entering a tunnel (upstream server completely unreachable).
        upstreamOffline = true

        val seekRead = readAsPlayer(testProxy, url, position = 120_000L)
        assertThat(seekRead.length).isEqualTo(songBytes.size - 120_000L)
        assertThat(seekRead.data).isEqualTo(songBytes.copyOfRange(120_000, songBytes.size))
        assertThat(upstreamCalls.get()).isEqualTo(1)
    }

    @Test
    fun `precacheTrack downloads once and reports cachedAmong for offline fallback`() = runBlocking {
        val (cache, _) = createRig()
        cache.updateActiveWindow(listOf("jellyfin://track0", "jellyfin://track1", "jellyfin://track2"))

        val outcome = cache.precacheTrack("jellyfin://track1", priorityIndex = 1)
        assertThat(outcome).isEqualTo(PrecacheOutcome.CACHED)
        assertThat(upstreamCalls.get()).isEqualTo(1)

        // Second pre-cache attempt is a cache hit with zero extra network calls.
        val repeatOutcome = cache.precacheTrack("jellyfin://track1", priorityIndex = 1)
        assertThat(repeatOutcome).isEqualTo(PrecacheOutcome.ALREADY_CACHED)
        assertThat(upstreamCalls.get()).isEqualTo(1)

        assertThat(cache.cachedAmong(listOf("jellyfin://track1", "jellyfin://track99")))
            .containsExactly("jellyfin://track1")
    }

    @Test
    fun `disabling stream cache bypasses cache and streams directly from upstream`() = runBlocking {
        settingsFlow.value = StreamCacheSettings(enabled = false)
        val (cache, testProxy) = createRig()
        check(testProxy.ensureReady())
        val url = checkNotNull(testProxy.getProxyUrl("trackDisabled"))

        val read = readAsPlayer(testProxy, url)
        assertThat(read.data).isEqualTo(songBytes)
        assertThat(upstreamCalls.get()).isEqualTo(1)
        assertThat(cache.store.stats.value.entryCount).isEqualTo(0)
        assertThat(cache.precacheTrack("jellyfin://trackDisabled", priorityIndex = 1))
            .isEqualTo(PrecacheOutcome.SKIPPED_DISABLED)
    }

    private class CachingTestProxy(
        client: OkHttpClient,
        cache: CloudStreamCache,
    ) : CloudStreamProxy<String>(client, { cache }) {
        override val allowedHostSuffixes = setOf("music.example")
        override val cacheExpirationMs = 0L
        override val proxyTag = "CachingTestProxy"
        override val routePath = "/jellyfin/{id}"
        override val routeParamName = "id"
        override val uriScheme = "jellyfin"
        override val routePrefix = "/jellyfin"
        override fun parseRouteParam(value: String): String = value
        override fun validateId(id: String): Boolean = id.isNotBlank()
        override fun formatIdForUrl(id: String): String = id
        override fun canonicalSourceUri(id: String): String = "jellyfin://$id"
        override fun cacheVariantOf(plan: StreamPlan.Upstream): String = StreamCacheStore.VARIANT_ORIGINAL
        override suspend fun planStream(id: String, range: CloudStreamSecurity.RangeHeaderValidation): StreamPlan =
            StreamPlan.Upstream("https://music.example/Audio/$id/stream", range.normalizedHeader)
    }

    private class PlayerRead(val length: Long, val data: ByteArray)

    private fun readAsPlayer(testProxy: CachingTestProxy, url: String, position: Long = 0L): PlayerRead {
        val dataSource = SafeHttpDataSource.Factory(
            playerClient,
            isAllowedLoopbackUri = testProxy::isProxyUri,
        ).createDataSource()
        try {
            val length = dataSource.open(DataSpec.Builder().setUri(uri(url)).setPosition(position).build())
            val data = Buffer()
            val chunk = ByteArray(16 * 1024)
            while (true) {
                val read = dataSource.read(chunk, 0, chunk.size)
                if (read == C.RESULT_END_OF_INPUT) break
                data.write(chunk, 0, read)
            }
            return PlayerRead(length, data.readByteArray())
        } finally {
            dataSource.close()
        }
    }

    private fun uri(address: String): Uri = mockk { every { this@mockk.toString() } returns address }
}
