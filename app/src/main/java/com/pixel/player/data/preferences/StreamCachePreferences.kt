package com.pixel.player.data.preferences

import androidx.compose.runtime.Immutable
import androidx.datastore.core.DataStore
import androidx.datastore.preferences.core.Preferences
import androidx.datastore.preferences.core.booleanPreferencesKey
import androidx.datastore.preferences.core.edit
import androidx.datastore.preferences.core.intPreferencesKey
import com.pixel.player.di.AppScope
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.stateIn
import javax.inject.Inject
import javax.inject.Singleton

/**
 * Rolling disk cache and queue pre-caching settings for cloud streams (Navidrome & Jellyfin).
 *
 * Kept separate from explicit offline downloads: entries are automatically evicted in LRU order
 * once the cache exceeds [maxSizeMb], while never touching permanent downloads.
 */
@Immutable
data class StreamCacheSettings(
    val enabled: Boolean = DEFAULT_ENABLED,
    val maxSizeMb: Int = DEFAULT_MAX_SIZE_MB,
    val precacheAheadCount: Int = DEFAULT_PRECACHE_AHEAD_COUNT,
    val precacheWifiOnly: Boolean = DEFAULT_PRECACHE_WIFI_ONLY,
) {
    val maxSizeBytes: Long
        get() = maxSizeMb.toLong() * BYTES_PER_MB

    companion object {
        const val DEFAULT_ENABLED = true
        const val DEFAULT_MAX_SIZE_MB = 1000
        const val DEFAULT_PRECACHE_AHEAD_COUNT = 3
        const val DEFAULT_PRECACHE_WIFI_ONLY = false
        const val BYTES_PER_MB = 1_000_000L

        val MAX_SIZE_MB_OPTIONS = listOf(250, 500, 1000, 2000, 5000)
        val PRECACHE_AHEAD_OPTIONS = listOf(0, 1, 2, 3, 5, 10)

        fun sanitizeMaxSizeMb(sizeMb: Int?): Int =
            sizeMb?.takeIf { it in MAX_SIZE_MB_OPTIONS } ?: DEFAULT_MAX_SIZE_MB

        fun sanitizePrecacheAheadCount(count: Int?): Int =
            count?.takeIf { it in PRECACHE_AHEAD_OPTIONS } ?: DEFAULT_PRECACHE_AHEAD_COUNT
    }
}

/** Keeps [settings] in memory so ExoPlayer's loading thread and the stream proxies can read them without blocking. */
@Singleton
class StreamCachePreferences @Inject constructor(
    private val dataStore: DataStore<Preferences>,
    @AppScope scope: CoroutineScope,
) {
    internal object Keys {
        val ENABLED = booleanPreferencesKey("stream_cache_enabled")
        val MAX_SIZE_MB = intPreferencesKey("stream_cache_max_size_mb")
        val PRECACHE_AHEAD_COUNT = intPreferencesKey("stream_cache_precache_ahead_count")
        val PRECACHE_WIFI_ONLY = booleanPreferencesKey("stream_cache_precache_wifi_only")
    }

    val settings: StateFlow<StreamCacheSettings> = dataStore.data
        .map { prefs ->
            StreamCacheSettings(
                enabled = prefs[Keys.ENABLED] ?: StreamCacheSettings.DEFAULT_ENABLED,
                maxSizeMb = StreamCacheSettings.sanitizeMaxSizeMb(prefs[Keys.MAX_SIZE_MB]),
                precacheAheadCount = StreamCacheSettings.sanitizePrecacheAheadCount(prefs[Keys.PRECACHE_AHEAD_COUNT]),
                precacheWifiOnly = prefs[Keys.PRECACHE_WIFI_ONLY] ?: StreamCacheSettings.DEFAULT_PRECACHE_WIFI_ONLY,
            )
        }
        .distinctUntilChanged()
        .stateIn(scope, SharingStarted.Eagerly, StreamCacheSettings())

    suspend fun setEnabled(enabled: Boolean) {
        dataStore.edit { it[Keys.ENABLED] = enabled }
    }

    suspend fun setMaxSizeMb(sizeMb: Int) {
        dataStore.edit { it[Keys.MAX_SIZE_MB] = StreamCacheSettings.sanitizeMaxSizeMb(sizeMb) }
    }

    suspend fun setPrecacheAheadCount(count: Int) {
        dataStore.edit {
            it[Keys.PRECACHE_AHEAD_COUNT] = StreamCacheSettings.sanitizePrecacheAheadCount(count)
        }
    }

    suspend fun setPrecacheWifiOnly(wifiOnly: Boolean) {
        dataStore.edit { it[Keys.PRECACHE_WIFI_ONLY] = wifiOnly }
    }
}
