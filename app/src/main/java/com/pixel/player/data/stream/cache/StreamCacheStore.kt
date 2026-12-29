package com.pixel.player.data.stream.cache

import androidx.compose.runtime.Immutable
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import timber.log.Timber
import java.io.File
import java.io.IOException
import java.security.MessageDigest

/** Metadata for one complete audio file stored in [StreamCacheStore]. */
@Serializable
data class StreamCacheEntry(
    val key: String,
    val sourceUri: String,
    val fileName: String,
    val variant: String,
    val contentType: String? = null,
    val sizeBytes: Long,
    val cachedAtMs: Long,
    val lastAccessedAtMs: Long,
)

/** A verified on-disk cached track and its metadata. */
data class CachedStreamFile(
    val entry: StreamCacheEntry,
    val file: File,
)

/** Current disk usage of the streaming playback cache, observed by settings UI. */
@Immutable
data class StreamCacheStats(
    val entryCount: Int = 0,
    val totalBytes: Long = 0L,
)

@Serializable
private data class StreamCacheIndex(
    val version: Int = INDEX_VERSION,
    val entries: List<StreamCacheEntry> = emptyList(),
) {
    companion object {
        const val INDEX_VERSION = 1
    }
}

/**
 * Crash-safe, LRU-evicting disk cache for streamed cloud audio files.
 *
 * All metadata lives inside [directory] (`index.json`) rather than Room, so Android's system
 * "Clear cache" keeps files and index in lockstep and alpha/release builds never require a
 * database schema change.
 *
 * Completed tracks are staged in `.part` files and atomically renamed into place on verified
 * completion. Eviction respects [protectedKeys] (such as the currently playing track and higher-
 * priority upcoming tracks in the pre-cache window) and always leaves [reservedFreeBytes] of free
 * space on the underlying volume.
 */
class StreamCacheStore internal constructor(
    private val directory: File,
    private val clock: () -> Long = System::currentTimeMillis,
    private val usableBytes: (File) -> Long = File::getUsableSpace,
    private val reservedFreeBytes: Long = DEFAULT_RESERVED_FREE_BYTES,
) {
    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }

    private val lock = Any()
    private var loaded = false
    private val entries = LinkedHashMap<String, StreamCacheEntry>()
    private val activePartFiles = HashSet<String>()
    private var lastTouchPersistMs = 0L

    private val _stats = MutableStateFlow(StreamCacheStats())
    val stats: StateFlow<StreamCacheStats> = _stats.asStateFlow()

    /** Ensures the on-disk index is loaded and publishes current [stats]. */
    fun refreshStats(): StreamCacheStats = synchronized(lock) {
        ensureLoadedLocked()
        _stats.value
    }

    /**
     * Returns the cached file for [canonicalSourceUri] if it exists and is non-empty on disk.
     * When [touch] is true, refreshes [StreamCacheEntry.lastAccessedAtMs] for LRU ordering.
     */
    fun get(canonicalSourceUri: String, touch: Boolean = true): CachedStreamFile? = synchronized(lock) {
        ensureLoadedLocked()
        val key = keyFor(canonicalSourceUri)
        val entry = entries[key] ?: return null
        val file = File(directory, entry.fileName)
        if (!file.isFile || file.length() <= 0L) {
            // The OS may clear cacheDir at any time; prune the stale index row cleanly.
            entries.remove(key)
            persistIndexLocked()
            publishStatsLocked()
            return null
        }
        val currentEntry = if (touch) {
            val now = clock()
            val updated = entry.copy(lastAccessedAtMs = now)
            entries[key] = updated
            if (now - lastTouchPersistMs >= TOUCH_PERSIST_INTERVAL_MS) {
                persistIndexLocked()
                lastTouchPersistMs = now
            }
            updated
        } else {
            entry
        }
        CachedStreamFile(currentEntry, file)
    }

    /** Returns the subset of [canonicalSourceUris] that currently have a valid file on disk. */
    fun cachedUrisAmong(canonicalSourceUris: Collection<String>): Set<String> = synchronized(lock) {
        if (canonicalSourceUris.isEmpty()) return emptySet()
        ensureLoadedLocked()
        var pruned = false
        val found = HashSet<String>()
        for (uri in canonicalSourceUris) {
            val key = keyFor(uri)
            val entry = entries[key] ?: continue
            val file = File(directory, entry.fileName)
            if (file.isFile && file.length() > 0L) {
                found += uri
            } else {
                entries.remove(key)
                pruned = true
            }
        }
        if (pruned) {
            persistIndexLocked()
            publishStatsLocked()
        }
        found
    }

    /** Allocates and registers a unique staging `.part` file for an in-flight download. */
    fun createPartFile(canonicalSourceUri: String, attemptId: String): File = synchronized(lock) {
        directory.mkdirs()
        ensureLoadedLocked()
        val name = "${keyFor(canonicalSourceUri)}.$attemptId$PART_SUFFIX"
        activePartFiles += name
        File(directory, name)
    }

    /** Unregisters [partFile] and removes it from disk if still present. */
    fun releasePartFile(partFile: File) = synchronized(lock) {
        activePartFiles -= partFile.name
        partFile.delete()
    }

    /**
     * Whether [additionalBytes] can fit within [maxSizeBytes] without evicting any entry in
     * [protectedKeys], while keeping at least [reservedFreeBytes] free on the storage volume.
     *
     * When [replacingKey] is already cached and will be replaced by the new download, its current
     * size is excluded from the protected footprint.
     */
    fun hasRoomFor(
        additionalBytes: Long,
        maxSizeBytes: Long,
        protectedKeys: Set<String> = emptySet(),
        replacingKey: String? = null,
    ): Boolean = synchronized(lock) {
        if (maxSizeBytes <= 0L || additionalBytes < 0L || additionalBytes > maxSizeBytes) return false
        directory.mkdirs()
        ensureLoadedLocked()

        val protectedBytes = entries.values.sumOf { entry ->
            if (entry.key in protectedKeys && entry.key != replacingKey) entry.sizeBytes else 0L
        }
        if (protectedBytes + additionalBytes > maxSizeBytes) return false

        // Estimate how much disk space could be reclaimed by evicting unpinned entries if needed.
        val reclaimableBytes = entries.values.sumOf { entry ->
            if (entry.key !in protectedKeys || entry.key == replacingKey) entry.sizeBytes else 0L
        }
        val effectiveUsable = usableBytes(directory) + reclaimableBytes
        effectiveUsable - additionalBytes >= reservedFreeBytes
    }

    /**
     * Atomically promotes [partFile] into the cache under [canonicalSourceUri], then evicts
     * least-recently-used unpinned entries until total size fits within [maxSizeBytes].
     *
     * Returns null if [partFile] is missing/empty or exceeds [maxSizeBytes].
     */
    fun commit(
        canonicalSourceUri: String,
        partFile: File,
        variant: String,
        contentType: String?,
        maxSizeBytes: Long,
        protectedKeys: Set<String> = emptySet(),
    ): CachedStreamFile? = synchronized(lock) {
        ensureLoadedLocked()
        activePartFiles -= partFile.name
        if (!partFile.isFile || partFile.length() <= 0L) {
            partFile.delete()
            return null
        }
        val sizeBytes = partFile.length()
        if (maxSizeBytes <= 0L || sizeBytes > maxSizeBytes) {
            partFile.delete()
            return null
        }

        val key = keyFor(canonicalSourceUri)
        val extension = audioExtensionFor(contentType)
        val targetName = "$key.$extension"
        val targetFile = File(directory, targetName)
        val previous = entries[key]

        // Evict unpinned entries BEFORE renaming if needed to keep disk space comfortable.
        evictToLimitLocked(
            maxSizeBytes = (maxSizeBytes - sizeBytes).coerceAtLeast(0L),
            protectedKeys = protectedKeys + key,
        )

        val protectedWithoutSelf = entries.values.sumOf { entry ->
            if (entry.key in protectedKeys && entry.key != key) entry.sizeBytes else 0L
        }
        if (protectedWithoutSelf + sizeBytes > maxSizeBytes) {
            partFile.delete()
            persistIndexLocked()
            publishStatsLocked()
            return null
        }

        if (!partFile.renameTo(targetFile)) {
            val copied = runCatching {
                partFile.copyTo(targetFile, overwrite = true)
                true
            }.getOrDefault(false)
            partFile.delete()
            if (!copied) return null
        }

        // Remove an older variant stored under a different file extension (e.g. .ogg -> .flac).
        if (previous != null && previous.fileName != targetName) {
            File(directory, previous.fileName).delete()
        }

        val now = clock()
        val entry = StreamCacheEntry(
            key = key,
            sourceUri = canonicalSourceUri,
            fileName = targetName,
            variant = variant,
            contentType = contentType,
            sizeBytes = sizeBytes,
            cachedAtMs = now,
            lastAccessedAtMs = now,
        )
        entries[key] = entry
        evictToLimitLocked(maxSizeBytes = maxSizeBytes, protectedKeys = protectedKeys + key)
        persistIndexLocked()
        lastTouchPersistMs = now
        publishStatsLocked()
        CachedStreamFile(entry, targetFile)
    }

    /** Trims the cache down to [maxSizeBytes] in LRU order, sparing [protectedKeys] when possible. */
    fun trimToLimit(maxSizeBytes: Long, protectedKeys: Set<String> = emptySet()) = synchronized(lock) {
        ensureLoadedLocked()
        val changed = evictToLimitLocked(maxSizeBytes, protectedKeys)
        if (changed) {
            persistIndexLocked()
            publishStatsLocked()
        }
    }

    /** Removes every cached track whose canonical source URI matches [matchesSourceUri]. */
    fun removeAll(matchesSourceUri: (String) -> Boolean): Int = synchronized(lock) {
        ensureLoadedLocked()
        val matchingKeys = entries.values
            .filter { matchesSourceUri(it.sourceUri) }
            .map(StreamCacheEntry::key)
        if (matchingKeys.isEmpty()) return 0
        for (key in matchingKeys) {
            entries.remove(key)?.let { File(directory, it.fileName).delete() }
        }
        persistIndexLocked()
        publishStatsLocked()
        matchingKeys.size
    }

    /** Deletes all cached tracks and resets the index (leaving active `.part` files untouched). */
    fun clear() = synchronized(lock) {
        ensureLoadedLocked()
        entries.values.forEach { File(directory, it.fileName).delete() }
        entries.clear()
        directory.listFiles().orEmpty()
            .filter { it.isFile && it.name !in activePartFiles && it.name != INDEX_FILE_NAME }
            .forEach(File::delete)
        persistIndexLocked()
        publishStatsLocked()
    }

    private fun evictToLimitLocked(maxSizeBytes: Long, protectedKeys: Set<String>): Boolean {
        var total = entries.values.sumOf(StreamCacheEntry::sizeBytes)
        if (total <= maxSizeBytes) return false

        var changed = false
        val unpinnedCandidates = entries.values
            .filter { it.key !in protectedKeys }
            .sortedWith(compareBy<StreamCacheEntry> { it.lastAccessedAtMs }.thenBy { it.cachedAtMs })
        for (candidate in unpinnedCandidates) {
            if (total <= maxSizeBytes) break
            entries.remove(candidate.key)
            File(directory, candidate.fileName).delete()
            total -= candidate.sizeBytes
            changed = true
        }
        return changed
    }

    private fun ensureLoadedLocked() {
        if (loaded) return
        loaded = true
        entries.clear()

        val indexFile = File(directory, INDEX_FILE_NAME)
        val parsed = if (indexFile.isFile) {
            runCatching { json.decodeFromString<StreamCacheIndex>(indexFile.readText()) }
                .onFailure { Timber.tag(TAG).w(it, "Could not parse stream cache index; rebuilding") }
                .getOrNull()
        } else {
            null
        }

        var indexDirty = false
        val referencedFiles = HashSet<String>()
        if (parsed != null && parsed.version == StreamCacheIndex.INDEX_VERSION) {
            for (entry in parsed.entries) {
                val file = File(directory, entry.fileName)
                val length = if (file.isFile) file.length() else 0L
                if (length > 0L) {
                    val normalized = if (length == entry.sizeBytes) entry else entry.copy(sizeBytes = length)
                    if (normalized !== entry) indexDirty = true
                    entries[entry.key] = normalized
                    referencedFiles += entry.fileName
                } else {
                    indexDirty = true
                }
            }
        } else if (indexFile.isFile) {
            indexDirty = true
        }

        // Remove orphaned audio files, stale temp files, and crashed `.part` files from earlier runs.
        directory.listFiles().orEmpty().forEach { file ->
            if (!file.isFile) return@forEach
            val name = file.name
            if (name == INDEX_FILE_NAME || name in referencedFiles || name in activePartFiles) return@forEach
            file.delete()
        }

        if (indexDirty) persistIndexLocked()
        publishStatsLocked()
    }

    private fun persistIndexLocked() {
        if (!directory.exists() && entries.isEmpty()) return
        directory.mkdirs()
        val payload = json.encodeToString(
            StreamCacheIndex.serializer(),
            StreamCacheIndex(entries = entries.values.toList()),
        )
        val target = File(directory, INDEX_FILE_NAME)
        val temp = File(directory, INDEX_TEMP_NAME)
        try {
            temp.writeText(payload)
            if (!temp.renameTo(target)) {
                target.writeText(payload)
                temp.delete()
            }
        } catch (e: IOException) {
            Timber.tag(TAG).w(e, "Failed to persist stream cache index")
            temp.delete()
        }
    }

    private fun publishStatsLocked() {
        _stats.value = StreamCacheStats(
            entryCount = entries.size,
            totalBytes = entries.values.sumOf(StreamCacheEntry::sizeBytes),
        )
    }

    companion object {
        private const val TAG = "StreamCacheStore"
        internal const val CACHE_DIR_NAME = "cloud_stream_cache"
        private const val INDEX_FILE_NAME = "index.json"
        private const val INDEX_TEMP_NAME = "index.json.tmp"
        private const val PART_SUFFIX = ".part"
        private const val TOUCH_PERSIST_INTERVAL_MS = 60_000L
        const val DEFAULT_RESERVED_FREE_BYTES = 300L * 1024L * 1024L
        const val VARIANT_ORIGINAL = "original"

        private val HEX_DIGITS = "0123456789abcdef".toCharArray()

        fun keyFor(canonicalSourceUri: String): String {
            val digest = MessageDigest.getInstance("SHA-256")
                .digest(canonicalSourceUri.toByteArray(Charsets.UTF_8))
            val out = CharArray(digest.size * 2)
            for (i in digest.indices) {
                val v = digest[i].toInt() and 0xFF
                out[i * 2] = HEX_DIGITS[v ushr 4]
                out[i * 2 + 1] = HEX_DIGITS[v and 0x0F]
            }
            return String(out)
        }

        fun audioExtensionFor(contentType: String?): String {
            val type = contentType?.substringBefore(';')?.trim()?.lowercase()
            return when (type) {
                "audio/flac", "audio/x-flac", "application/x-flac" -> "flac"
                "audio/ogg", "application/ogg", "video/ogg" -> "ogg"
                "audio/opus" -> "opus"
                "audio/mp4", "audio/m4a", "audio/x-m4a", "application/mp4", "video/mp4" -> "m4a"
                "audio/aac", "audio/aacp", "audio/x-aac", "audio/adts" -> "aac"
                "audio/wav", "audio/x-wav" -> "wav"
                "audio/webm", "video/webm" -> "webm"
                "audio/x-matroska", "video/x-matroska" -> "mka"
                "audio/3gpp", "video/3gpp" -> "3gp"
                else -> "mp3"
            }
        }
    }
}
