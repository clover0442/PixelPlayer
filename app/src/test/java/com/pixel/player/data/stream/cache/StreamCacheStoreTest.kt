package com.pixel.player.data.stream.cache

import com.google.common.truth.Truth.assertThat
import com.pixel.player.data.preferences.StreamCacheSettings
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.File

class StreamCacheStoreTest {

    @TempDir
    lateinit var tempDir: File

    private var nowMs = 1_000L
    private var freeBytes = 10L * 1024L * 1024L * 1024L

    private fun newStore(
        dir: File = tempDir.resolve("cache"),
        reservedFreeBytes: Long = StreamCacheStore.DEFAULT_RESERVED_FREE_BYTES,
    ) = StreamCacheStore(
        directory = dir,
        clock = { nowMs },
        usableBytes = { freeBytes },
        reservedFreeBytes = reservedFreeBytes,
    )

    private fun put(
        store: StreamCacheStore,
        uri: String,
        size: Int,
        variant: String = StreamCacheStore.VARIANT_ORIGINAL,
        contentType: String = "audio/flac",
        maxSizeBytes: Long = 10_000L,
        protectedKeys: Set<String> = emptySet(),
    ): CachedStreamFile? {
        val part = store.createPartFile(uri, "attempt-${nowMs++}")
        part.writeBytes(ByteArray(size) { (it % 251).toByte() })
        return store.commit(
            canonicalSourceUri = uri,
            partFile = part,
            variant = variant,
            contentType = contentType,
            maxSizeBytes = maxSizeBytes,
            protectedKeys = protectedKeys,
        )
    }

    @Test
    fun `commits files atomically, reports stats, and reloads persisted index across restarts`() {
        val dir = tempDir.resolve("persist")
        val store = newStore(dir)

        val saved = put(store, "navidrome://acc1/song1", size = 512, contentType = "audio/ogg")
        assertThat(saved).isNotNull()
        assertThat(saved!!.file.extension).isEqualTo("ogg")
        assertThat(saved.file.length()).isEqualTo(512L)
        assertThat(store.stats.value).isEqualTo(StreamCacheStats(entryCount = 1, totalBytes = 512L))

        val reloaded = newStore(dir)
        assertThat(reloaded.refreshStats()).isEqualTo(StreamCacheStats(entryCount = 1, totalBytes = 512L))
        val hit = reloaded.get("navidrome://acc1/song1")
        assertThat(hit).isNotNull()
        assertThat(hit!!.entry.variant).isEqualTo(StreamCacheStore.VARIANT_ORIGINAL)
        assertThat(hit.file.length()).isEqualTo(512L)
    }

    @Test
    fun `evicts least recently accessed entries when exceeding maxSizeBytes`() {
        val store = newStore()
        put(store, "navidrome://acc/1", size = 400, maxSizeBytes = 1_000L)
        nowMs += 100
        put(store, "navidrome://acc/2", size = 400, maxSizeBytes = 1_000L)

        // Touch song 1 so song 2 becomes the least recently used entry.
        nowMs += 100
        assertThat(store.get("navidrome://acc/1", touch = true)).isNotNull()

        nowMs += 100
        put(store, "navidrome://acc/3", size = 400, maxSizeBytes = 1_000L)

        assertThat(store.get("navidrome://acc/1", touch = false)).isNotNull()
        assertThat(store.get("navidrome://acc/2", touch = false)).isNull()
        assertThat(store.get("navidrome://acc/3", touch = false)).isNotNull()
        assertThat(store.stats.value).isEqualTo(StreamCacheStats(entryCount = 2, totalBytes = 800L))
    }

    @Test
    fun `never evicts protected tracks and refuses thrashing when protected window fills budget`() {
        val store = newStore()
        val uri1 = "navidrome://acc/1"
        val uri2 = "navidrome://acc/2"
        val uri3 = "navidrome://acc/3"
        val key1 = StreamCacheStore.keyFor(uri1)
        val key2 = StreamCacheStore.keyFor(uri2)

        put(store, uri1, size = 450, maxSizeBytes = 1_000L)
        put(store, uri2, size = 450, maxSizeBytes = 1_000L, protectedKeys = setOf(key1))

        // Both song 1 and song 2 are protected (900 bytes total); a 400-byte song 3 cannot fit.
        assertThat(store.hasRoomFor(400L, maxSizeBytes = 1_000L, protectedKeys = setOf(key1, key2))).isFalse()
        val committed = put(store, uri3, size = 400, maxSizeBytes = 1_000L, protectedKeys = setOf(key1, key2))
        assertThat(committed).isNull()

        assertThat(store.get(uri1, touch = false)).isNotNull()
        assertThat(store.get(uri2, touch = false)).isNotNull()
        assertThat(store.get(uri3, touch = false)).isNull()
    }

    @Test
    fun `respects reserved free disk space before accepting new cache entries`() {
        freeBytes = 350L
        val store = newStore(reservedFreeBytes = 300L)

        assertThat(store.hasRoomFor(40L, maxSizeBytes = 1_000L)).isTrue()
        assertThat(store.hasRoomFor(60L, maxSizeBytes = 1_000L)).isFalse()
    }

    @Test
    fun `reconciles OS-deleted files and cleans orphaned part files on load`() {
        val dir = tempDir.resolve("reconcile")
        val store = newStore(dir)
        val saved = put(store, "jellyfin://item1", size = 300)!!
        File(dir, "stale.attempt.part").writeText("leftover")
        File(dir, "orphan.mp3").writeText("orphan")

        // Simulate OS clearing one cached audio file while index remains.
        saved.file.delete()

        val reloaded = newStore(dir)
        assertThat(reloaded.refreshStats()).isEqualTo(StreamCacheStats(entryCount = 0, totalBytes = 0L))
        assertThat(reloaded.get("jellyfin://item1")).isNull()
        assertThat(File(dir, "stale.attempt.part").exists()).isFalse()
        assertThat(File(dir, "orphan.mp3").exists()).isFalse()
    }

    @Test
    fun `upgrading a cached transcode to original replaces old extension cleanly`() {
        val store = newStore()
        val uri = "navidrome://acc/1"
        val transcoded = put(store, uri, size = 200, variant = "opus-128", contentType = "audio/ogg")!!
        assertThat(transcoded.file.extension).isEqualTo("ogg")

        val upgraded = put(store, uri, size = 500, variant = StreamCacheStore.VARIANT_ORIGINAL, contentType = "audio/flac")!!
        assertThat(upgraded.file.extension).isEqualTo("flac")
        assertThat(transcoded.file.exists()).isFalse()
        assertThat(upgraded.file.exists()).isTrue()
        assertThat(store.stats.value).isEqualTo(StreamCacheStats(entryCount = 1, totalBytes = 500L))
    }

    @Test
    fun `removeAll deletes only matching account entries and clear wipes everything`() {
        val store = newStore()
        put(store, "navidrome://accA/1", size = 200)
        put(store, "navidrome://accB/1", size = 300)
        put(store, "jellyfin://item1", size = 400)

        val removed = store.removeAll { it.startsWith("navidrome://accA/") }
        assertThat(removed).isEqualTo(1)
        assertThat(store.get("navidrome://accA/1")).isNull()
        assertThat(store.get("navidrome://accB/1")).isNotNull()
        assertThat(store.get("jellyfin://item1")).isNotNull()
        assertThat(store.stats.value).isEqualTo(StreamCacheStats(entryCount = 2, totalBytes = 700L))

        store.clear()
        assertThat(store.stats.value).isEqualTo(StreamCacheStats(entryCount = 0, totalBytes = 0L))
        assertThat(store.cachedUrisAmong(listOf("navidrome://accB/1", "jellyfin://item1"))).isEmpty()
    }

    @Test
    fun `sanitizes preferences and evaluates variant sufficiency`() {
        assertThat(StreamCacheSettings.sanitizeMaxSizeMb(500)).isEqualTo(500)
        assertThat(StreamCacheSettings.sanitizeMaxSizeMb(999)).isEqualTo(StreamCacheSettings.DEFAULT_MAX_SIZE_MB)
        assertThat(StreamCacheSettings.sanitizePrecacheAheadCount(5)).isEqualTo(5)
        assertThat(StreamCacheSettings.sanitizePrecacheAheadCount(99)).isEqualTo(StreamCacheSettings.DEFAULT_PRECACHE_AHEAD_COUNT)

        // Original satisfies any desired quality; metered network reuses any cached copy.
        assertThat(CloudStreamCache.isVariantSufficient("original", "opus-128", metered = false)).isTrue()
        assertThat(CloudStreamCache.isVariantSufficient("opus-128", "opus-128", metered = false)).isTrue()
        assertThat(CloudStreamCache.isVariantSufficient("opus-128", "original", metered = false)).isFalse()
        assertThat(CloudStreamCache.isVariantSufficient("opus-128", "original", metered = true)).isTrue()
    }
}
