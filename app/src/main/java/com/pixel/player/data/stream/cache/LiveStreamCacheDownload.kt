package com.pixel.player.data.stream.cache

import com.pixel.player.data.stream.CloudStreamSecurity
import com.pixel.player.data.stream.StreamLength
import com.pixel.player.data.stream.UnsafeStreamException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import timber.log.Timber
import java.io.Closeable
import java.io.File
import java.io.FileNotFoundException
import java.io.FileOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.RandomAccessFile
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/** Headers observed on the HTTP 200 upstream response of a [LiveStreamCacheDownload]. */
data class LiveStreamHeaders(
    val statusCode: Int,
    val contentType: String?,
    val acceptRanges: String?,
    val contentDurationSeconds: Double?,
    val contentLength: Long?,
    val streamLength: StreamLength,
)

/** Outcome of opening the upstream request in [LiveStreamCacheDownload]. */
sealed interface LiveStreamStart {
    data class Ready(val headers: LiveStreamHeaders) : LiveStreamStart
    data class UpstreamHttpError(val code: Int) : LiveStreamStart
    data class UnsupportedMediaType(val contentType: String?) : LiveStreamStart
    data object PayloadTooLarge : LiveStreamStart
    data object NotCacheable : LiveStreamStart
    data class UnsafeStream(val cause: UnsafeStreamException) : LiveStreamStart
    data class Failed(val cause: IOException) : LiveStreamStart
}

/** Terminal outcome of a [LiveStreamCacheDownload]. */
sealed interface LiveStreamOutcome {
    data class Completed(val cachedFile: CachedStreamFile) : LiveStreamOutcome
    data class NotCacheable(val reason: String) : LiveStreamOutcome
    data class PermanentFailure(val reason: String) : LiveStreamOutcome
    data class RetryableFailure(val cause: Throwable?) : LiveStreamOutcome
    data object Cancelled : LiveStreamOutcome
}

/**
 * Streams one cloud track from byte 0 to EOF into a `.part` file at full network speed while
 * zero or more concurrent readers (such as [com.pixel.player.data.stream.CloudStreamProxy])
 * tail the growing file.
 *
 * This lets an uncached track start playing immediately with zero added latency, finish caching
 * well ahead of ExoPlayer's RAM buffer (surviving dead zones mid-track), and share a single
 * upstream request when a pre-cached track is skipped to before pre-caching finishes.
 */
class LiveStreamCacheDownload(
    val canonicalSourceUri: String,
    val variant: String,
    private val url: String,
    private val headers: Map<String, String>,
    private val allowedHostSuffixes: Set<String>,
    private val client: OkHttpClient,
    private val store: StreamCacheStore,
    private val maxSizeBytesProvider: () -> Long,
    private val protectedKeysProvider: () -> Set<String>,
    private val onFinished: (LiveStreamCacheDownload) -> Unit,
    private val onReaderCountChanged: (LiveStreamCacheDownload, Int) -> Unit,
) {
    val key: String = StreamCacheStore.keyFor(canonicalSourceUri)

    private enum class State { RUNNING, COMPLETED, FAILED }

    private val lock = ReentrantLock()
    private val stateChanged = lock.newCondition()
    private val headersReady = CompletableDeferred<LiveStreamStart>()
    private val completion = CompletableDeferred<LiveStreamOutcome>()

    private var state: State = State.RUNNING
    private var committing: Boolean = false
    private var writtenBytes: Long = 0L
    private var completedFile: File? = null
    private var failure: Throwable? = null
    private var activeReaders: Int = 0
    private var partFile: File? = null
    private var partReleased: Boolean = false
    private var job: Job? = null

    val bytesDownloaded: Long
        get() = lock.withLock { writtenBytes }

    val readerCount: Int
        get() = lock.withLock { activeReaders }

    val isRunning: Boolean
        get() = lock.withLock { state == State.RUNNING }

    fun start(scope: CoroutineScope) {
        lock.withLock {
            if (job != null) return
            job = scope.launch(Dispatchers.IO) { runDownload() }
        }
    }

    suspend fun awaitHeaders(): LiveStreamStart = headersReady.await()

    suspend fun awaitCompletion(): LiveStreamOutcome = completion.await()

    /** Cancels the download and wakes any waiting readers. */
    fun cancel() {
        val runningJob = lock.withLock { job }
        runningJob?.cancel()
    }

    /**
     * Opens a streaming [InputStream] starting at [startOffset]. Reads bytes already on disk
     * immediately and waits cooperatively for subsequent bytes until EOF or failure.
     */
    @Throws(IOException::class)
    fun openInputStream(startOffset: Long = 0L): InputStream {
        require(startOffset >= 0L) { "Negative startOffset: $startOffset" }
        while (true) {
            val (file, isCompleted) = lock.withLock {
                awaitCommitFinishedLocked()
                val done = completedFile
                if (done != null) {
                    done to true
                } else {
                    val activePart = partFile
                    if (state == State.FAILED && startOffset >= writtenBytes) {
                        throw IOException("Live cache download failed", failure)
                    }
                    if (activePart == null || partReleased) {
                        throw IOException("Cache part file is not available")
                    }
                    activeReaders++
                    activePart to false
                }
            }

            if (isCompleted) {
                return openCompletedStream(file, startOffset)
            }

            onReaderCountChanged(this, readerCount)
            try {
                val raf = RandomAccessFile(file, "r")
                try {
                    if (startOffset > 0L) raf.seek(startOffset)
                    return TailInputStream(raf, startOffset)
                } catch (e: IOException) {
                    closeQuietly(raf)
                    throw e
                }
            } catch (e: FileNotFoundException) {
                // If commit renamed the part file right before RandomAccessFile opened it, retry
                // against the committed cache file instead of failing the reader.
                detachReader()
                val switchedToCompleted = lock.withLock {
                    awaitCommitFinishedLocked()
                    completedFile != null
                }
                if (!switchedToCompleted) throw e
            } catch (e: IOException) {
                detachReader()
                throw e
            }
        }
    }

    private fun openCompletedStream(file: File, startOffset: Long): InputStream {
        val raf = RandomAccessFile(file, "r")
        try {
            if (startOffset > 0L) raf.seek(startOffset)
            return CompletedFileInputStream(raf)
        } catch (e: IOException) {
            closeQuietly(raf)
            throw e
        }
    }

    private fun awaitCommitFinishedLocked() {
        while (committing) {
            try {
                stateChanged.await()
            } catch (_: InterruptedException) {
                Thread.currentThread().interrupt()
                throw InterruptedIOException("Interrupted while awaiting cache commit")
            }
        }
    }

    private suspend fun runDownload() {
        var outcome: LiveStreamOutcome = LiveStreamOutcome.Cancelled
        try {
            val httpUrl = url.toHttpUrlOrNull()
                ?: throw UnsafeStreamException("Invalid upstream stream URL")
            val requestBuilder = Request.Builder()
                .url(httpUrl)
                .header("Accept-Encoding", "identity")
            headers.forEach { (name, value) -> requestBuilder.header(name, value) }

            outcome = CloudStreamSecurity.executeSafeStreamCall(
                client = client,
                initialRequest = requestBuilder.build(),
                allowedHostSuffixes = allowedHostSuffixes,
                allowHttpForAllowedHosts = true,
            ) { response ->
                handleResponse(response)
            }
        } catch (e: CancellationException) {
            outcome = LiveStreamOutcome.Cancelled
            fail(e, LiveStreamStart.Failed(IOException("Download cancelled", e)))
            throw e
        } catch (e: UnsafeStreamException) {
            outcome = LiveStreamOutcome.PermanentFailure("Unsafe stream URL")
            fail(e, LiveStreamStart.UnsafeStream(e))
        } catch (e: IOException) {
            outcome = LiveStreamOutcome.RetryableFailure(e)
            fail(e, LiveStreamStart.Failed(e))
        } catch (e: Exception) {
            Timber.tag(TAG).w(e, "Unexpected error during stream cache download")
            val io = IOException(e.message ?: "Unexpected stream cache error", e)
            outcome = LiveStreamOutcome.RetryableFailure(io)
            fail(io, LiveStreamStart.Failed(io))
        } finally {
            completion.complete(outcome)
            onFinished(this)
        }
    }

    private suspend fun handleResponse(response: okhttp3.Response): LiveStreamOutcome {
        val code = response.code
        if (code != 200) {
            val error = IOException("Upstream returned HTTP $code")
            fail(error, LiveStreamStart.UpstreamHttpError(code))
            return if (code in RETRYABLE_HTTP_CODES) {
                LiveStreamOutcome.RetryableFailure(error)
            } else {
                LiveStreamOutcome.PermanentFailure("HTTP $code")
            }
        }

        val contentType = response.header("Content-Type")
        if (!CloudStreamSecurity.isSupportedAudioContentType(contentType)) {
            val error = IOException("Unsupported audio Content-Type: $contentType")
            fail(error, LiveStreamStart.UnsupportedMediaType(contentType))
            return LiveStreamOutcome.PermanentFailure("Unsupported Content-Type: $contentType")
        }

        val contentLengthHeader = response.header("Content-Length")
        if (!CloudStreamSecurity.isAcceptableContentLength(contentLengthHeader)) {
            val error = IOException("Stream exceeds max allowed size")
            fail(error, LiveStreamStart.PayloadTooLarge)
            return LiveStreamOutcome.PermanentFailure("Payload too large")
        }

        val expectedLength = response.body.contentLength().takeIf { it >= 0L }
        val maxSizeBytes = maxSizeBytesProvider()
        val protectedKeys = protectedKeysProvider()
        val requiredBytes = expectedLength ?: 1L
        if (!store.hasRoomFor(requiredBytes, maxSizeBytes, protectedKeys, replacingKey = key)) {
            val error = IOException("Stream does not fit cache budget")
            fail(error, LiveStreamStart.NotCacheable)
            return LiveStreamOutcome.NotCacheable("Does not fit cache budget")
        }

        val createdPart = store.createPartFile(canonicalSourceUri, UUID.randomUUID().toString())
        val streamHeaders = LiveStreamHeaders(
            statusCode = code,
            contentType = contentType,
            acceptRanges = response.header("Accept-Ranges"),
            contentDurationSeconds = response.header("X-Content-Duration")?.toDoubleOrNull(),
            contentLength = expectedLength,
            streamLength = StreamLength.of(response),
        )

        val output = try {
            FileOutputStream(createdPart)
        } catch (e: IOException) {
            store.releasePartFile(createdPart)
            fail(e, LiveStreamStart.NotCacheable)
            return LiveStreamOutcome.NotCacheable("Could not open cache part file")
        }

        lock.withLock {
            partFile = createdPart
        }
        headersReady.complete(LiveStreamStart.Ready(streamHeaders))

        var copied = 0L
        var lastBudgetCheckBytes = 0L
        try {
            output.use { out ->
                val input = response.body.byteStream()
                val buffer = ByteArray(COPY_BUFFER_BYTES)
                while (true) {
                    currentCoroutineContext().ensureActive()
                    val count = input.read(buffer)
                    if (count < 0) break
                    if (count == 0) continue

                    val nextTotal = copied + count
                    if (nextTotal > CloudStreamSecurity.MAX_STREAM_CONTENT_LENGTH_BYTES) {
                        throw IOException("Stream exceeded maximum allowed size while downloading")
                    }
                    if (nextTotal - lastBudgetCheckBytes >= BUDGET_CHECK_INTERVAL_BYTES) {
                        val currentLimit = maxSizeBytesProvider()
                        if (!store.hasRoomFor(nextTotal, currentLimit, protectedKeysProvider(), replacingKey = key)) {
                            throw CacheBudgetExceededException("Stream exceeded cache budget at $nextTotal bytes")
                        }
                        lastBudgetCheckBytes = nextTotal
                    }

                    // Unbuffered FileOutputStream.write publishes directly into the OS page cache
                    // before writtenBytes advances so tailing readers see all bytes immediately.
                    out.write(buffer, 0, count)
                    copied = nextTotal
                    lock.withLock {
                        writtenBytes = copied
                        stateChanged.signalAll()
                    }
                }
            }
        } catch (e: CacheBudgetExceededException) {
            fail(e, LiveStreamStart.NotCacheable)
            return LiveStreamOutcome.NotCacheable(e.message ?: "Exceeded cache budget")
        } catch (e: CancellationException) {
            fail(e, LiveStreamStart.Failed(IOException("Download cancelled", e)))
            throw e
        } catch (e: IOException) {
            fail(e, LiveStreamStart.Failed(e))
            return LiveStreamOutcome.RetryableFailure(e)
        }

        if (copied <= 0L) {
            val error = IOException("Upstream audio stream was empty")
            fail(error, LiveStreamStart.Failed(error))
            return LiveStreamOutcome.RetryableFailure(error)
        }
        if (expectedLength != null && copied != expectedLength) {
            val error = IOException("Upstream audio stream ended early ($copied/$expectedLength bytes)")
            fail(error, LiveStreamStart.Failed(error))
            return LiveStreamOutcome.RetryableFailure(error)
        }

        lock.withLock {
            committing = true
        }
        val committed = try {
            store.commit(
                canonicalSourceUri = canonicalSourceUri,
                partFile = createdPart,
                variant = variant,
                contentType = contentType,
                maxSizeBytes = maxSizeBytesProvider(),
                protectedKeys = protectedKeysProvider(),
            )
        } catch (t: Throwable) {
            lock.withLock {
                committing = false
                stateChanged.signalAll()
            }
            throw t
        }
        if (committed == null) {
            lock.withLock {
                committing = false
                stateChanged.signalAll()
            }
            val error = IOException("Could not commit cached stream")
            fail(error, LiveStreamStart.NotCacheable)
            return LiveStreamOutcome.NotCacheable("Could not commit cached stream")
        }

        lock.withLock {
            completedFile = committed.file
            partReleased = true
            committing = false
            state = State.COMPLETED
            stateChanged.signalAll()
        }
        return LiveStreamOutcome.Completed(committed)
    }

    private fun fail(error: Throwable, startResult: LiveStreamStart) {
        headersReady.complete(startResult)
        var partToRelease: File? = null
        lock.withLock {
            if (state == State.COMPLETED) return
            committing = false
            state = State.FAILED
            failure = error
            if (activeReaders == 0 && !partReleased) {
                partReleased = true
                partToRelease = partFile
            }
            stateChanged.signalAll()
        }
        partToRelease?.let(store::releasePartFile)
    }

    private fun detachReader() {
        var partToRelease: File? = null
        val remaining = lock.withLock {
            activeReaders = (activeReaders - 1).coerceAtLeast(0)
            if (activeReaders == 0 && state == State.FAILED && !partReleased) {
                partReleased = true
                partToRelease = partFile
            }
            activeReaders
        }
        partToRelease?.let(store::releasePartFile)
        onReaderCountChanged(this, remaining)
    }

    private fun closeQuietly(closeable: Closeable) {
        try {
            closeable.close()
        } catch (_: Exception) {
            // Best-effort cleanup.
        }
    }

    private inner class TailInputStream(
        private val raf: RandomAccessFile,
        initialOffset: Long,
    ) : InputStream() {
        private var position: Long = initialOffset
        private val closed = AtomicBoolean(false)

        override fun read(): Int {
            val single = ByteArray(1)
            val count = read(single, 0, 1)
            return if (count == -1) -1 else single[0].toInt() and 0xFF
        }

        override fun read(b: ByteArray, off: Int, len: Int): Int {
            if (len == 0) return 0
            while (true) {
                val toRead = lock.withLock {
                    if (closed.get()) throw IOException("Stream closed")
                    val available = writtenBytes - position
                    when {
                        available > 0L -> minOf(len.toLong(), available).toInt()
                        state == State.COMPLETED -> return -1
                        state == State.FAILED -> throw IOException("Upstream cache stream failed", failure)
                        else -> {
                            try {
                                stateChanged.await()
                            } catch (_: InterruptedException) {
                                Thread.currentThread().interrupt()
                                throw InterruptedIOException("Interrupted while reading cached stream")
                            }
                            0
                        }
                    }
                }
                if (toRead > 0) {
                    val count = raf.read(b, off, toRead)
                    if (count < 0) return -1
                    position += count
                    return count
                }
            }
        }

        override fun close() {
            if (!closed.compareAndSet(false, true)) return
            lock.withLock {
                stateChanged.signalAll()
            }
            closeQuietly(raf)
            detachReader()
        }
    }

    private class CompletedFileInputStream(private val raf: RandomAccessFile) : InputStream() {
        override fun read(): Int = raf.read()
        override fun read(b: ByteArray, off: Int, len: Int): Int = raf.read(b, off, len)
        override fun close() = raf.close()
    }

    private class CacheBudgetExceededException(message: String) : IOException(message)

    companion object {
        private const val TAG = "LiveStreamCacheDownload"
        private const val COPY_BUFFER_BYTES = 64 * 1024
        private const val BUDGET_CHECK_INTERVAL_BYTES = 2L * 1024L * 1024L
        private val RETRYABLE_HTTP_CODES = setOf(408, 429, 502, 503, 504)
    }
}
