package com.pixel.player.data.stream.cache

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import androidx.annotation.OptIn
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.Player
import androidx.media3.common.Timeline
import androidx.media3.common.util.UnstableApi
import com.pixel.player.data.media.cloudUri
import com.pixel.player.data.service.player.DualPlayerEngine
import com.pixel.player.utils.MediaItemBuilder
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.drop
import kotlinx.coroutines.launch
import timber.log.Timber
import java.util.Collections
import javax.inject.Inject
import javax.inject.Singleton

/** A queued cloud track candidate for pre-caching along with its optional artwork URI. */
internal data class QueuedCloudTrack(
    val uri: String,
    val albumArtUri: String?,
)

/**
 * Collects the ordered cloud pre-cache window starting from [currentIndex]:
 * index 0 is the current item (if it is a cloud song), followed by up to [aheadCount] upcoming
 * cloud songs in active playback order (respecting [repeatMode], [shuffleModeEnabled], and
 * [circularQueuePlayback]).
 *
 * Local tracks and internet radio streams are skipped without consuming the [aheadCount] quota,
 * while bounding the total queue walk to [maxScanSteps] so giant local queues stay O(1) on the
 * main thread. Duplicate URIs (e.g. under [Player.REPEAT_MODE_ONE] or short looping queues) are
 * emitted at most once.
 */
internal fun collectPrecacheWindow(
    timeline: Timeline,
    currentIndex: Int,
    repeatMode: Int,
    shuffleModeEnabled: Boolean,
    circularQueuePlayback: Boolean,
    aheadCount: Int,
    maxScanSteps: Int = DEFAULT_MAX_SCAN_STEPS,
): List<QueuedCloudTrack> {
    if (timeline.isEmpty || currentIndex !in 0 until timeline.windowCount) return emptyList()

    val window = Timeline.Window()
    val result = ArrayList<QueuedCloudTrack>(aheadCount + 1)
    val seenUris = HashSet<String>()
    val visitedIndices = HashSet<Int>()

    fun MediaItem.toCloudTrack(): QueuedCloudTrack? {
        val uri = cloudUri() ?: return null
        val artwork = mediaMetadata.extras?.getString(MediaItemBuilder.EXTERNAL_EXTRA_ALBUM_ART)
            ?: mediaMetadata.artworkUri?.toString()
        return QueuedCloudTrack(uri = uri, albumArtUri = artwork)
    }

    visitedIndices += currentIndex
    timeline.getWindow(currentIndex, window)
    val currentTrack = window.mediaItem.toCloudTrack()
    if (currentTrack != null && seenUris.add(currentTrack.uri)) {
        result += currentTrack
    }
    if (aheadCount <= 0) return result

    var upcomingCount = 0
    var cursor = currentIndex
    val stepLimit = minOf(timeline.windowCount, maxOf(maxScanSteps, aheadCount + 1))

    for (step in 0 until stepLimit) {
        if (upcomingCount >= aheadCount) break
        val next = nextQueueIndex(
            timeline = timeline,
            index = cursor,
            repeatMode = repeatMode,
            shuffleModeEnabled = shuffleModeEnabled,
            circularQueuePlayback = circularQueuePlayback,
        )
        if (next == C.INDEX_UNSET || !visitedIndices.add(next)) break
        cursor = next
        timeline.getWindow(next, window)
        val track = window.mediaItem.toCloudTrack() ?: continue
        if (seenUris.add(track.uri)) {
            result += track
            upcomingCount++
        }
    }
    return result
}

private fun nextQueueIndex(
    timeline: Timeline,
    index: Int,
    repeatMode: Int,
    shuffleModeEnabled: Boolean,
    circularQueuePlayback: Boolean,
): Int {
    if (repeatMode == Player.REPEAT_MODE_ONE) return index
    val next = timeline.getNextWindowIndex(index, repeatMode, shuffleModeEnabled)
    return when {
        next != C.INDEX_UNSET -> next
        circularQueuePlayback && !timeline.isEmpty -> timeline.getFirstWindowIndex(shuffleModeEnabled)
        else -> C.INDEX_UNSET
    }
}

private const val DEFAULT_MAX_SCAN_STEPS = 32

/**
 * Watches the active player in [DualPlayerEngine] and proactively pre-caches upcoming cloud
 * tracks (Navidrome & Jellyfin) in playback order while music plays.
 *
 * Pre-caching runs sequentially (one track at a time, strictly in playback order) so the very next
 * song always finishes first on flaky commuter connections, and never competes with an uncached
 * currently playing track. When connectivity returns after a dead zone (tunnel, subway, cellular
 * handoff), a [ConnectivityManager.NetworkCallback] immediately triggers another pass.
 */
@OptIn(UnstableApi::class)
@Singleton
class StreamCacheCoordinator internal constructor(
    private val cache: CloudStreamCache,
    private val connectivityManager: ConnectivityManager?,
    private val debounceMs: Long = PREFETCH_DEBOUNCE_MS,
    private val networkRecoveryDebounceMs: Long = NETWORK_RECOVERY_DEBOUNCE_MS,
    private val retryDelaysMs: LongArray = RETRY_DELAYS_MS,
) {
    @Inject
    constructor(
        @ApplicationContext context: Context,
        cache: CloudStreamCache,
    ) : this(
        cache = cache,
        connectivityManager = context.getSystemService(ConnectivityManager::class.java),
    )

    private var engine: DualPlayerEngine? = null
    private var scope: CoroutineScope? = null
    private var observedPlayer: Player? = null
    private var prefetchJob: Job? = null
    private var settingsJob: Job? = null
    private var networkCallback: ConnectivityManager.NetworkCallback? = null
    private var retryAttempt: Int = 0

    /** URIs that returned a permanent error (404/401/415) during this playback service session. */
    private val permanentlyFailedUris: MutableSet<String> = Collections.synchronizedSet(HashSet())

    private val playerListener = object : Player.Listener {
        override fun onMediaItemTransition(mediaItem: MediaItem?, reason: Int) {
            retryAttempt = 0
            schedulePrefetch(debounceMs)
        }

        override fun onTimelineChanged(timeline: Timeline, reason: Int) {
            if (reason == Player.TIMELINE_CHANGE_REASON_PLAYLIST_CHANGED) {
                retryAttempt = 0
                schedulePrefetch(debounceMs)
            }
        }

        override fun onPlayWhenReadyChanged(playWhenReady: Boolean, reason: Int) {
            if (playWhenReady) {
                retryAttempt = 0
                schedulePrefetch(debounceMs)
            } else {
                prefetchJob?.cancel()
                prefetchJob = null
            }
        }

        override fun onPlaybackStateChanged(playbackState: Int) {
            if (playbackState == Player.STATE_READY || playbackState == Player.STATE_BUFFERING) {
                if (prefetchJob?.isActive != true) {
                    schedulePrefetch(debounceMs)
                }
            } else if (playbackState == Player.STATE_IDLE || playbackState == Player.STATE_ENDED) {
                prefetchJob?.cancel()
                prefetchJob = null
            }
        }

        override fun onRepeatModeChanged(repeatMode: Int) {
            retryAttempt = 0
            schedulePrefetch(debounceMs)
        }

        override fun onShuffleModeEnabledChanged(shuffleModeEnabled: Boolean) {
            retryAttempt = 0
            schedulePrefetch(debounceMs)
        }
    }

    private val playerSwapListener: (Player) -> Unit = { newPlayer ->
        observedPlayer?.removeListener(playerListener)
        observedPlayer = newPlayer
        newPlayer.addListener(playerListener)
        retryAttempt = 0
        schedulePrefetch(debounceMs)
    }

    fun attach(engine: DualPlayerEngine, serviceScope: CoroutineScope) {
        detach()
        this.engine = engine
        this.scope = serviceScope
        permanentlyFailedUris.clear()
        retryAttempt = 0

        val master = engine.masterPlayer
        observedPlayer = master
        master.addListener(playerListener)
        engine.addPlayerSwapListener(playerSwapListener)

        settingsJob = serviceScope.launch {
            cache.settings.drop(1).collect {
                permanentlyFailedUris.clear()
                retryAttempt = 0
                schedulePrefetch(debounceMs = 0L)
            }
        }

        registerNetworkCallback()
        schedulePrefetch(debounceMs)
    }

    fun detach() {
        unregisterNetworkCallback()
        prefetchJob?.cancel()
        prefetchJob = null
        settingsJob?.cancel()
        settingsJob = null
        observedPlayer?.removeListener(playerListener)
        observedPlayer = null
        engine?.removePlayerSwapListener(playerSwapListener)
        engine = null
        scope = null
        cache.updateActiveWindow(emptyList())
    }

    private fun registerNetworkCallback() {
        val cm = connectivityManager ?: return
        val initialCaps = cm.activeNetwork?.let { runCatching { cm.getNetworkCapabilities(it) }.getOrNull() }
        var lastValidated = initialCaps.isValidatedInternet()
        var lastUnmetered = initialCaps.isUnmetered()
        val callback = object : ConnectivityManager.NetworkCallback() {
            override fun onAvailable(network: Network) {
                val wasValidated = lastValidated
                lastValidated = true
                if (!wasValidated) {
                    onNetworkRecovered()
                }
            }

            override fun onLost(network: Network) {
                lastValidated = false
                lastUnmetered = false
            }

            override fun onCapabilitiesChanged(network: Network, networkCapabilities: NetworkCapabilities) {
                val validated = networkCapabilities.isValidatedInternet()
                val unmetered = networkCapabilities.isUnmetered()
                val gainedConnectivity = validated && !lastValidated
                val becameUnmetered = validated && unmetered && !lastUnmetered
                lastValidated = validated
                lastUnmetered = unmetered
                // Only wake on real connectivity recovery or metered -> Wi-Fi transitions so
                // routine signal-strength / link-speed updates never interrupt an active pass.
                if (gainedConnectivity || becameUnmetered) {
                    onNetworkRecovered()
                }
            }
        }
        networkCallback = callback
        try {
            cm.registerDefaultNetworkCallback(callback)
        } catch (e: Exception) {
            Timber.tag(TAG).w(e, "Could not register network callback for stream cache")
        }
    }

    private fun unregisterNetworkCallback() {
        val callback = networkCallback ?: return
        networkCallback = null
        try {
            connectivityManager?.unregisterNetworkCallback(callback)
        } catch (_: Exception) {
            // Already unregistered or ConnectivityManager unavailable during teardown.
        }
    }

    private fun NetworkCapabilities?.isValidatedInternet(): Boolean =
        this != null &&
            hasCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET) &&
            hasCapability(NetworkCapabilities.NET_CAPABILITY_VALIDATED)

    private fun NetworkCapabilities?.isUnmetered(): Boolean =
        this != null && hasCapability(NetworkCapabilities.NET_CAPABILITY_NOT_METERED)

    private fun onNetworkRecovered() {
        val currentScope = scope ?: return
        currentScope.launch {
            retryAttempt = 0
            schedulePrefetch(networkRecoveryDebounceMs)
        }
    }

    private fun hasActiveNetwork(): Boolean {
        val cm = connectivityManager ?: return true
        return cm.activeNetwork != null
    }

    /** Captures the current playback window on the main thread and launches sequential pre-caching. */
    internal fun schedulePrefetch(debounceMs: Long) {
        val currentScope = scope ?: return
        val currentEngine = engine ?: return
        val player = observedPlayer ?: return

        prefetchJob?.cancel()
        prefetchJob = null

        val settings = cache.settings.value
        if (!settings.enabled) {
            cache.updateActiveWindow(emptyList())
            return
        }

        val currentItem = player.currentMediaItem
        val currentCloudUri = currentItem?.cloudUri()
        val window = collectPrecacheWindow(
            timeline = player.currentTimeline,
            currentIndex = player.currentMediaItemIndex,
            repeatMode = player.repeatMode,
            shuffleModeEnabled = player.shuffleModeEnabled,
            circularQueuePlayback = currentEngine.circularQueuePlayback,
            aheadCount = settings.precacheAheadCount,
        )
        cache.updateActiveWindow(window.map(QueuedCloudTrack::uri))

        val isPlaybackActive = player.playWhenReady &&
            player.playbackState != Player.STATE_IDLE &&
            player.playbackState != Player.STATE_ENDED
        if (!isPlaybackActive || window.isEmpty()) return

        val hasCurrentCloudTrack = currentCloudUri != null && window.firstOrNull()?.uri == currentCloudUri
        val upcomingTracks = if (hasCurrentCloudTrack) window.drop(1) else window
        if (upcomingTracks.isEmpty() && !hasCurrentCloudTrack) return

        prefetchJob = currentScope.launch {
            if (debounceMs > 0L) delay(debounceMs)
            runPrefetchPass(
                currentCloudUri = currentCloudUri.takeIf { hasCurrentCloudTrack },
                upcomingTracks = upcomingTracks,
            )
        }
    }

    private suspend fun runPrefetchPass(
        currentCloudUri: String?,
        upcomingTracks: List<QueuedCloudTrack>,
    ) {
        if (!hasActiveNetwork()) return

        // If Track 0 is actively being downloaded by CloudStreamProxy, wait for it to finish
        // before pre-caching Track +1 so playback gets 100% bandwidth first.
        if (currentCloudUri != null) {
            awaitActiveCurrentDownload(currentCloudUri)
        }

        if (upcomingTracks.isEmpty()) return

        val basePriority = if (currentCloudUri != null) 1 else 0
        for ((offset, track) in upcomingTracks.withIndex()) {
            if (track.uri in permanentlyFailedUris) continue
            if (!hasActiveNetwork()) return

            val outcome = try {
                cache.precacheTrack(
                    requestedUri = track.uri,
                    priorityIndex = basePriority + offset,
                    albumArtUri = track.albumArtUri,
                )
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                Timber.tag(TAG).w(e, "Pre-cache failed unexpectedly for %s", track.uri)
                PrecacheOutcome.RETRYABLE_FAILURE
            }

            when (outcome) {
                PrecacheOutcome.CACHED,
                PrecacheOutcome.ALREADY_CACHED,
                PrecacheOutcome.SKIPPED_DOWNLOADED -> {
                    retryAttempt = 0
                }
                PrecacheOutcome.SKIPPED_DISABLED,
                PrecacheOutcome.SKIPPED_METERED,
                PrecacheOutcome.SKIPPED_BUDGET -> {
                    // Stop here: either disabled, waiting for Wi-Fi, or budget exhausted by closer tracks.
                    return
                }
                PrecacheOutcome.PERMANENT_FAILURE -> {
                    permanentlyFailedUris += track.uri
                }
                PrecacheOutcome.RETRYABLE_FAILURE -> {
                    scheduleBackoffRetry()
                    return
                }
            }
        }
    }

    private suspend fun awaitActiveCurrentDownload(currentCloudUri: String) {
        val canonical = cache.canonicalSourceUri(currentCloudUri)
        val key = StreamCacheStore.keyFor(canonical)
        val settings = cache.settings.value
        if (!settings.enabled) return
        // Check whether CloudStreamProxy already has an active LiveStreamCacheDownload for Track 0.
        // We don't start a separate download for Track 0 here to avoid double-fetching if Track 0
        // started playing directly before caching was turned on.
        val active = cache.findAnyInFlight(key) ?: return
        active.awaitCompletion()
    }

    private suspend fun scheduleBackoffRetry() {
        val delayMs = retryDelaysMs.getOrNull(retryAttempt) ?: return
        retryAttempt++
        delay(delayMs)
        prefetchJob = null
        schedulePrefetch(debounceMs = 0L)
    }

    companion object {
        private const val TAG = "StreamCacheCoordinator"

        /** Lets rapid skips and initial playback startup settle before pre-caching next tracks. */
        internal const val PREFETCH_DEBOUNCE_MS = 1_200L
        internal const val NETWORK_RECOVERY_DEBOUNCE_MS = 500L
        internal val RETRY_DELAYS_MS = longArrayOf(5_000L, 15_000L, 45_000L)
    }
}
