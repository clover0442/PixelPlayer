package com.pixel.player.data.stream.cache

import android.content.Context
import android.net.Uri
import coil.imageLoader
import coil.request.CachePolicy
import coil.request.ImageRequest
import com.pixel.player.data.jellyfin.JellyfinRepository
import com.pixel.player.data.navidrome.NavidromeAccountStore
import com.pixel.player.data.navidrome.NavidromeAccounts
import com.pixel.player.data.navidrome.NavidromeSongUri
import com.pixel.player.data.navidrome.playback.ActiveNetworkMeteredState
import com.pixel.player.data.navidrome.playback.NavidromeStreamProfileSelector
import com.pixel.player.data.offline.CloudOfflineRepository
import com.pixel.player.data.preferences.StreamCachePreferences
import com.pixel.player.data.preferences.StreamCacheSettings
import com.pixel.player.data.stream.CloudStreamSecurity
import com.pixel.player.di.AppScope
import dagger.hilt.android.qualifiers.ApplicationContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import timber.log.Timber
import java.io.File
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import javax.inject.Inject
import javax.inject.Singleton

/** Result of a single pre-cache attempt by [CloudStreamCache.precacheTrack]. */
enum class PrecacheOutcome {
    CACHED,
    ALREADY_CACHED,
    SKIPPED_DISABLED,
    SKIPPED_DOWNLOADED,
    SKIPPED_METERED,
    SKIPPED_BUDGET,
    RETRYABLE_FAILURE,
    PERMANENT_FAILURE,
}

/** Resolved upstream source for caching a cloud song. */
data class CloudCacheSource(
    val canonicalSourceUri: String,
    val url: String,
    val headers: Map<String, String>,
    val allowedHostSuffixes: Set<String>,
    val variant: String,
)

/**
 * Coordinates the rolling disk playback cache for streamed cloud tracks (Navidrome & Jellyfin).
 *
 * Shared by:
 * - [com.pixel.player.data.service.player.DualPlayerEngine] (`CloudSourceResolver`) to play
 *   already-cached tracks directly from disk with zero network access;
 * - [com.pixel.player.data.stream.CloudStreamProxy] to cache the currently playing track at full
 *   network speed while feeding ExoPlayer immediately, and to attach to in-flight pre-caches;
 * - [StreamCacheCoordinator] to proactively pre-cache upcoming tracks in queue order.
 */
@Singleton
class CloudStreamCache internal constructor(
    internal val store: StreamCacheStore,
    private val preferences: StreamCachePreferences,
    private val offlineRepository: dagger.Lazy<CloudOfflineRepository>,
    private val navidromeAccounts: dagger.Lazy<NavidromeAccounts>,
    private val navidromeAccountStore: dagger.Lazy<NavidromeAccountStore>,
    private val navidromeProfileSelector: dagger.Lazy<NavidromeStreamProfileSelector>,
    private val jellyfinRepository: dagger.Lazy<JellyfinRepository>,
    private val networkMeteredState: ActiveNetworkMeteredState,
    private val baseOkHttpClient: dagger.Lazy<OkHttpClient>,
    private val coverWarmer: suspend (String) -> Unit,
    private val appScope: CoroutineScope,
    private val readerGraceMs: Long = READER_GRACE_MS,
) {
    @Inject
    constructor(
        @ApplicationContext context: Context,
        preferences: StreamCachePreferences,
        offlineRepository: dagger.Lazy<CloudOfflineRepository>,
        navidromeAccounts: dagger.Lazy<NavidromeAccounts>,
        navidromeAccountStore: dagger.Lazy<NavidromeAccountStore>,
        navidromeProfileSelector: dagger.Lazy<NavidromeStreamProfileSelector>,
        jellyfinRepository: dagger.Lazy<JellyfinRepository>,
        networkMeteredState: ActiveNetworkMeteredState,
        baseOkHttpClient: dagger.Lazy<OkHttpClient>,
        @AppScope appScope: CoroutineScope,
    ) : this(
        store = StreamCacheStore(File(context.cacheDir, StreamCacheStore.CACHE_DIR_NAME)),
        preferences = preferences,
        offlineRepository = offlineRepository,
        navidromeAccounts = navidromeAccounts,
        navidromeAccountStore = navidromeAccountStore,
        navidromeProfileSelector = navidromeProfileSelector,
        jellyfinRepository = jellyfinRepository,
        networkMeteredState = networkMeteredState,
        baseOkHttpClient = baseOkHttpClient,
        coverWarmer = { coverUri ->
            runCatching {
                context.imageLoader.execute(
                    ImageRequest.Builder(context)
                        .data(coverUri)
                        .size(COVER_SIZE_PX)
                        .memoryCachePolicy(CachePolicy.DISABLED)
                        .build()
                )
            }
        },
        appScope = appScope,
    )

    private val downloadClient: OkHttpClient by lazy {
        baseOkHttpClient.get().newBuilder()
            .connectTimeout(CONNECT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            .readTimeout(READ_TIMEOUT_SECONDS, TimeUnit.SECONDS)
            .followRedirects(false)
            .followSslRedirects(false)
            .dns(CloudStreamSecurity.createSafeStreamDns(baseOkHttpClient.get().dns))
            .build()
    }

    private val windowLock = Any()

    /** Ordered keys of the active playback window: index 0 is the current track, 1..N are upcoming. */
    @Volatile
    private var activeWindowKeys: List<String> = emptyList()

    /** Active in-flight downloads keyed by cache key (SHA-256 of canonical URI). */
    private val inFlight = ConcurrentHashMap<String, LiveStreamCacheDownload>()
    private val graceJobs = ConcurrentHashMap<String, Job>()

    val stats: StateFlow<StreamCacheStats> = store.stats
    val settings: StateFlow<StreamCacheSettings> = preferences.settings

    init {
        appScope.launch(Dispatchers.IO) {
            preferences.settings.collect { current ->
                if (current.enabled) {
                    store.trimToLimit(current.maxSizeBytes, protectedKeys = currentPlayingKeySet())
                }
            }
        }
    }

    fun isEnabled(): Boolean = preferences.settings.value.enabled

    suspend fun refreshStats(): StreamCacheStats = withContext(Dispatchers.IO) {
        store.refreshStats()
    }

    /**
     * Returns the local `file://` URI of a cached copy of [requestedUri], updating its LRU access
     * timestamp, or null when caching is disabled or the track is not cached.
     */
    suspend fun resolveCachedUri(requestedUri: String): Uri? = withContext(Dispatchers.IO) {
        if (!isEnabled()) return@withContext null
        val canonical = canonicalSourceUri(requestedUri)
        store.get(canonical, touch = true)?.file?.let(Uri::fromFile)
    }

    /** Returns the absolute path of a cached copy of [requestedUri], or null when absent. */
    suspend fun resolveCachedPath(requestedUri: String): String? = withContext(Dispatchers.IO) {
        if (!isEnabled()) return@withContext null
        val canonical = canonicalSourceUri(requestedUri)
        store.get(canonical, touch = false)?.file?.absolutePath
    }

    /**
     * Returns the subset of [requestedUris] that can play offline right now from the stream cache.
     */
    suspend fun cachedAmong(requestedUris: Collection<String>): Set<String> = withContext(Dispatchers.IO) {
        if (!isEnabled() || requestedUris.isEmpty()) return@withContext emptySet()
        val canonicalByRequested = requestedUris.associateWith(::canonicalSourceUri)
        val cachedCanonical = store.cachedUrisAmong(canonicalByRequested.values)
        if (cachedCanonical.isEmpty()) return@withContext emptySet()
        requestedUris.filterTo(HashSet()) { uri -> canonicalByRequested[uri] in cachedCanonical }
    }

    /**
     * Synchronous lookup used by [com.pixel.player.data.stream.CloudStreamProxy] to answer seeks
     * directly from disk once a live stream finishes caching.
     */
    fun getCachedFile(requestedUri: String, requiredVariant: String? = null): CachedStreamFile? {
        if (!isEnabled()) return null
        val cached = store.get(canonicalSourceUri(requestedUri), touch = true) ?: return null
        if (requiredVariant != null && cached.entry.variant != requiredVariant) return null
        return cached
    }

    /** Returns an active in-flight download for [requestedUri] matching [variant], if any. */
    fun findInFlight(requestedUri: String, variant: String): LiveStreamCacheDownload? {
        if (!isEnabled()) return null
        val key = StreamCacheStore.keyFor(canonicalSourceUri(requestedUri))
        return inFlight[key]?.takeIf { it.variant == variant && it.isRunning }
    }

    internal fun findAnyInFlight(key: String): LiveStreamCacheDownload? =
        inFlight[key]?.takeIf { it.isRunning }

    /**
     * Joins an existing in-flight download for [canonicalSourceUri] & [variant], or starts a new
     * cache-through [LiveStreamCacheDownload] from byte 0 using the caller's upstream request details.
     */
    fun getOrStartLiveDownload(
        canonicalSourceUri: String,
        variant: String,
        url: String,
        headers: Map<String, String>,
        allowedHostSuffixes: Set<String>,
        client: OkHttpClient,
    ): LiveStreamCacheDownload? {
        if (!isEnabled()) return null
        val canonical = canonicalSourceUri(canonicalSourceUri)
        val key = StreamCacheStore.keyFor(canonical)

        while (true) {
            val existing = inFlight[key]
            if (existing != null && existing.isRunning) {
                if (existing.variant == variant) {
                    graceJobs.remove(key)?.cancel()
                    return existing
                }
                // A different quality is already being downloaded; let this request stream directly.
                return null
            }

            val created = LiveStreamCacheDownload(
                canonicalSourceUri = canonical,
                variant = variant,
                url = url,
                headers = headers,
                allowedHostSuffixes = allowedHostSuffixes,
                client = client,
                store = store,
                maxSizeBytesProvider = { preferences.settings.value.maxSizeBytes },
                protectedKeysProvider = { protectedKeysFor(key) },
                onFinished = { finished ->
                    inFlight.remove(key, finished)
                    graceJobs.remove(key)?.cancel()
                },
                onReaderCountChanged = { download, readers ->
                    onLiveReaderCountChanged(download, readers)
                },
            )
            val raced = if (existing == null) {
                inFlight.putIfAbsent(key, created)
            } else if (inFlight.replace(key, existing, created)) {
                null
            } else {
                inFlight[key]
            }
            if (raced == null) {
                graceJobs.remove(key)?.cancel()
                created.start(appScope)
                return created
            }
        }
    }

    /**
     * Updates the ordered priority window `[currentTrack, next1, next2, ...]` so eviction never
     * drops closer tracks to make room for farther tracks, and cancels orphaned downloads from
     * abandoned queues.
     */
    fun updateActiveWindow(requestedUris: List<String>) {
        val keys = requestedUris.map { StreamCacheStore.keyFor(canonicalSourceUri(it)) }.distinct()
        val keySet = keys.toSet()
        synchronized(windowLock) {
            activeWindowKeys = keys
        }
        inFlight.values.forEach { download ->
            if (download.key !in keySet && download.readerCount == 0) {
                graceJobs.remove(download.key)?.cancel()
                download.cancel()
            }
        }
    }

    /**
     * Ensures [requestedUri] (at position [priorityIndex] in the active window, where 0 is the
     * currently playing track) is cached on disk.
     *
     * If a [LiveStreamCacheDownload] for this track is already running (for example, started by
     * live playback of Track 0), this awaits its completion instead of opening a second connection.
     */
    suspend fun precacheTrack(
        requestedUri: String,
        priorityIndex: Int,
        albumArtUri: String? = null,
    ): PrecacheOutcome = withContext(Dispatchers.IO) {
        val currentSettings = preferences.settings.value
        if (!currentSettings.enabled) return@withContext PrecacheOutcome.SKIPPED_DISABLED

        val canonical = canonicalSourceUri(requestedUri)
        val key = StreamCacheStore.keyFor(canonical)

        // Never duplicate tracks already saved permanently for offline playback.
        val isDownloaded = runCatching { offlineRepository.get().resolveLocalUri(canonical) != null }
            .getOrDefault(false)
        if (isDownloaded) return@withContext PrecacheOutcome.SKIPPED_DOWNLOADED

        // If live playback is already downloading this track, wait for it so we never double-fetch
        // and so Track 0 gets full bandwidth before Track +1 starts.
        inFlight[key]?.takeIf { it.isRunning }?.let { active ->
            return@withContext when (active.awaitCompletion()) {
                is LiveStreamOutcome.Completed -> {
                    warmCoverIfPresent(albumArtUri)
                    PrecacheOutcome.CACHED
                }
                is LiveStreamOutcome.NotCacheable -> PrecacheOutcome.SKIPPED_BUDGET
                is LiveStreamOutcome.PermanentFailure -> PrecacheOutcome.PERMANENT_FAILURE
                is LiveStreamOutcome.RetryableFailure -> PrecacheOutcome.RETRYABLE_FAILURE
                LiveStreamOutcome.Cancelled -> PrecacheOutcome.RETRYABLE_FAILURE
            }
        }

        val metered = networkMeteredState.isMetered()
        val existing = store.get(canonical, touch = false)
        val source = resolveSource(canonical) ?: return@withContext PrecacheOutcome.PERMANENT_FAILURE

        if (existing != null && isVariantSufficient(existing.entry.variant, source.variant, metered)) {
            warmCoverIfPresent(albumArtUri)
            return@withContext PrecacheOutcome.ALREADY_CACHED
        }

        // Wi-Fi-only restricts background pre-caching of upcoming tracks (and background upgrades);
        // Track 0 itself caches on the fly through CloudStreamProxy at zero extra data cost.
        if (priorityIndex > 0 && currentSettings.precacheWifiOnly && metered) {
            return@withContext PrecacheOutcome.SKIPPED_METERED
        }

        val protectedKeys = protectedKeysBefore(priorityIndex)
        if (!store.hasRoomFor(1L, currentSettings.maxSizeBytes, protectedKeys, replacingKey = key)) {
            return@withContext PrecacheOutcome.SKIPPED_BUDGET
        }

        val download = getOrStartLiveDownload(
            canonicalSourceUri = source.canonicalSourceUri,
            variant = source.variant,
            url = source.url,
            headers = source.headers,
            allowedHostSuffixes = source.allowedHostSuffixes,
            client = downloadClient,
        ) ?: return@withContext PrecacheOutcome.RETRYABLE_FAILURE

        when (download.awaitCompletion()) {
            is LiveStreamOutcome.Completed -> {
                warmCoverIfPresent(albumArtUri)
                PrecacheOutcome.CACHED
            }
            is LiveStreamOutcome.NotCacheable -> PrecacheOutcome.SKIPPED_BUDGET
            is LiveStreamOutcome.PermanentFailure -> PrecacheOutcome.PERMANENT_FAILURE
            is LiveStreamOutcome.RetryableFailure -> PrecacheOutcome.RETRYABLE_FAILURE
            LiveStreamOutcome.Cancelled -> PrecacheOutcome.RETRYABLE_FAILURE
        }
    }

    /** Removes all cached tracks belonging to accounts matched by [matches] and cancels their downloads. */
    suspend fun removeAll(matches: (String) -> Boolean) = withContext(Dispatchers.IO) {
        inFlight.values
            .filter { matches(it.canonicalSourceUri) }
            .forEach { download ->
                graceJobs.remove(download.key)?.cancel()
                download.cancel()
            }
        store.removeAll(matches)
    }

    /** Cancels in-flight cache downloads for [accountId] when credentials or server URL change. */
    fun invalidateNavidromeAccount(accountId: String) {
        val prefix = "navidrome://$accountId/"
        inFlight.values
            .filter { it.canonicalSourceUri.startsWith(prefix) }
            .forEach { download ->
                graceJobs.remove(download.key)?.cancel()
                download.cancel()
            }
    }

    /** Clears all cached audio files and cancels background cache downloads. */
    suspend fun clear() = withContext(Dispatchers.IO) {
        graceJobs.values.forEach { it.cancel() }
        graceJobs.clear()
        inFlight.values.forEach { it.cancel() }
        store.clear()
    }

    internal fun canonicalSourceUri(sourceUri: String): String {
        val ref = NavidromeSongUri.parse(sourceUri) ?: return sourceUri
        if (ref.accountId != null) return sourceUri
        val legacyAccountId = navidromeAccountStore.get().legacyAccountId ?: return sourceUri
        return NavidromeSongUri.build(legacyAccountId, ref.songId)
    }

    private suspend fun warmCoverIfPresent(albumArtUri: String?) {
        val uri = albumArtUri?.takeIf { it.isNotBlank() } ?: return
        try {
            coverWarmer(uri)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Timber.tag(TAG).d(e, "Could not warm artwork for pre-cached track")
        }
    }

    private suspend fun resolveSource(canonicalSourceUri: String): CloudCacheSource? =
        when (CloudOfflineRepository.providerFor(canonicalSourceUri)) {
            "navidrome" -> {
                val ref = NavidromeSongUri.parse(canonicalSourceUri)
                if (ref == null || !CloudStreamSecurity.validateNavidromeSongId(ref.songId)) {
                    null
                } else {
                    val repository = navidromeAccounts.get().forSong(ref)?.takeIf { it.isLoggedIn }
                    val host = repository?.serverUrl?.toHttpUrlOrNull()?.host
                    if (repository == null || host == null) {
                        null
                    } else {
                        val profile = navidromeProfileSelector.get().streamProfile(repository.api)
                        val url = repository.getStreamUrl(ref.songId, profile.streamParams())
                        if (url.isBlank()) {
                            null
                        } else {
                            CloudCacheSource(
                                canonicalSourceUri = canonicalSourceUri,
                                url = url,
                                headers = emptyMap(),
                                allowedHostSuffixes = setOf(host),
                                variant = profile.cacheKey,
                            )
                        }
                    }
                }
            }
            "jellyfin" -> {
                val itemId = canonicalSourceUri.substringAfter("://")
                if (!CloudStreamSecurity.validateJellyfinItemId(itemId)) {
                    null
                } else {
                    val repository = jellyfinRepository.get()
                    val host = repository.serverUrl?.toHttpUrlOrNull()?.host
                    if (host == null) {
                        null
                    } else {
                        val url = repository.getStreamUrl(itemId)
                        val authHeader = repository.getAuthorizationHeader()
                        if (url.isBlank()) {
                            null
                        } else {
                            CloudCacheSource(
                                canonicalSourceUri = canonicalSourceUri,
                                url = url,
                                headers = authHeader?.let { mapOf("Authorization" to it) }.orEmpty(),
                                allowedHostSuffixes = setOf(host),
                                variant = StreamCacheStore.VARIANT_ORIGINAL,
                            )
                        }
                    }
                }
            }
            else -> null
        }

    private fun onLiveReaderCountChanged(download: LiveStreamCacheDownload, readers: Int) {
        val key = download.key
        if (readers > 0) {
            graceJobs.remove(key)?.cancel()
            return
        }
        // Keep the download alive if the track is still in the active playback/pre-cache window
        // (for instance, ExoPlayer briefly closing the initial M4A/OGG probe before seeking back).
        val window = activeWindowKeys
        if (key in window) return
        // Once the coordinator has moved the active window elsewhere, cancel abandoned downloads
        // right away; keep the brief grace period only when no window is attached.
        if (window.isNotEmpty() || readerGraceMs <= 0L) {
            graceJobs.remove(key)?.cancel()
            download.cancel()
            return
        }
        graceJobs.remove(key)?.cancel()
        graceJobs[key] = appScope.launch {
            delay(readerGraceMs)
            graceJobs.remove(key)
            if (download.readerCount == 0 && key !in activeWindowKeys) {
                download.cancel()
            }
        }
    }

    private fun protectedKeysFor(key: String): Set<String> {
        val window = activeWindowKeys
        val idx = window.indexOf(key)
        return when {
            idx <= 0 -> currentPlayingKeySet()
            else -> window.subList(0, idx).toSet()
        }
    }

    private fun protectedKeysBefore(priorityIndex: Int): Set<String> {
        val window = activeWindowKeys
        if (priorityIndex <= 0 || window.isEmpty()) return emptySet()
        return window.take(priorityIndex.coerceAtMost(window.size)).toSet()
    }

    private fun currentPlayingKeySet(): Set<String> =
        activeWindowKeys.firstOrNull()?.let(::setOf).orEmpty()

    companion object {
        private const val TAG = "CloudStreamCache"
        private const val CONNECT_TIMEOUT_SECONDS = 10L
        private const val READ_TIMEOUT_SECONDS = 30L
        private const val COVER_SIZE_PX = 800

        /** Keeps a live download alive briefly while ExoPlayer closes an initial container probe. */
        internal const val READER_GRACE_MS = 5_000L

        /**
         * Whether an already-cached [cachedVariant] satisfies [desiredVariant] without re-fetching.
         *
         * Original quality always satisfies any requested transcode profile. On metered networks,
         * any already-cached variant is reused rather than burning mobile data to re-fetch.
         */
        internal fun isVariantSufficient(
            cachedVariant: String,
            desiredVariant: String,
            metered: Boolean,
        ): Boolean =
            cachedVariant == desiredVariant ||
                cachedVariant == StreamCacheStore.VARIANT_ORIGINAL ||
                metered
    }
}
