package com.pixel.player.data.preferences

import androidx.datastore.preferences.core.PreferenceDataStoreFactory
import androidx.datastore.preferences.core.edit
import com.google.common.truth.Truth.assertThat
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.File

class StreamCachePreferencesTest {

    @TempDir
    lateinit var tempDir: File

    @Test
    fun `persists settings changes and sanitizes unsupported stored values`() = runBlocking {
        val storeScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
        try {
            val dataStore = PreferenceDataStoreFactory.create(
                scope = storeScope,
                produceFile = { File(tempDir, "stream_cache.preferences_pb") },
            )
            val prefs = StreamCachePreferences(dataStore, storeScope)

            assertThat(prefs.settings.value).isEqualTo(
                StreamCacheSettings(
                    enabled = true,
                    maxSizeMb = 1000,
                    precacheAheadCount = 3,
                    precacheWifiOnly = false,
                )
            )

            prefs.setEnabled(false)
            prefs.setMaxSizeMb(2000)
            prefs.setPrecacheAheadCount(5)
            prefs.setPrecacheWifiOnly(true)

            val updated = withTimeout(5_000L) {
                prefs.settings.first {
                    !it.enabled && it.maxSizeMb == 2000 && it.precacheAheadCount == 5 && it.precacheWifiOnly
                }
            }
            assertThat(updated.maxSizeBytes).isEqualTo(2_000_000_000L)

            // Unsupported raw values (e.g. from a hand-edited backup) fall back to safe defaults.
            dataStore.edit {
                it[StreamCachePreferences.Keys.MAX_SIZE_MB] = 777
                it[StreamCachePreferences.Keys.PRECACHE_AHEAD_COUNT] = 42
            }
            val sanitized = withTimeout(5_000L) {
                prefs.settings.first {
                    it.maxSizeMb == StreamCacheSettings.DEFAULT_MAX_SIZE_MB &&
                        it.precacheAheadCount == StreamCacheSettings.DEFAULT_PRECACHE_AHEAD_COUNT
                }
            }
            assertThat(sanitized.maxSizeMb).isEqualTo(StreamCacheSettings.DEFAULT_MAX_SIZE_MB)
            assertThat(sanitized.precacheAheadCount).isEqualTo(StreamCacheSettings.DEFAULT_PRECACHE_AHEAD_COUNT)
        } finally {
            storeScope.cancel()
        }
    }
}
