package com.pixel.player.data.stream.cache

import android.net.Uri
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.Player
import androidx.media3.common.Timeline
import com.google.common.truth.Truth.assertThat
import com.pixel.player.data.preferences.StreamCacheSettings
import com.pixel.player.data.service.player.DualPlayerEngine
import io.mockk.coEvery
import io.mockk.coVerify
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test

@OptIn(ExperimentalCoroutinesApi::class)
class StreamCacheCoordinatorTest {

    private fun mediaItem(uriString: String, id: String = uriString): MediaItem {
        val mockUri = mockk<Uri> { every { this@mockk.toString() } returns uriString }
        return MediaItem.Builder()
            .setMediaId(id)
            .setUri(mockUri)
            .build()
    }

    private class TestTimeline(
        private val items: List<MediaItem>,
        private val shuffleOrder: List<Int> = items.indices.toList(),
    ) : Timeline() {
        override fun getWindowCount(): Int = items.size

        override fun getWindow(windowIndex: Int, window: Window, defaultPositionProjectionUs: Long): Window =
            window.also { it.mediaItem = items[windowIndex] }

        override fun getPeriodCount(): Int = items.size

        override fun getPeriod(periodIndex: Int, period: Period, setIds: Boolean): Period = period

        override fun getIndexOfPeriod(uid: Any): Int = uid as Int

        override fun getUidOfPeriod(periodIndex: Int): Any = periodIndex

        override fun getFirstWindowIndex(shuffleModeEnabled: Boolean): Int =
            if (items.isEmpty()) C.INDEX_UNSET else if (shuffleModeEnabled) shuffleOrder.first() else 0

        override fun getLastWindowIndex(shuffleModeEnabled: Boolean): Int =
            if (items.isEmpty()) C.INDEX_UNSET else if (shuffleModeEnabled) shuffleOrder.last() else items.lastIndex

        override fun getNextWindowIndex(windowIndex: Int, repeatMode: Int, shuffleModeEnabled: Boolean): Int {
            if (items.isEmpty()) return C.INDEX_UNSET
            if (repeatMode == Player.REPEAT_MODE_ONE) return windowIndex
            val order = if (shuffleModeEnabled) shuffleOrder else items.indices.toList()
            val pos = order.indexOf(windowIndex)
            if (pos < 0) return C.INDEX_UNSET
            return when {
                pos + 1 < order.size -> order[pos + 1]
                repeatMode == Player.REPEAT_MODE_ALL -> order.first()
                else -> C.INDEX_UNSET
            }
        }
    }

    @Test
    fun `collectPrecacheWindow returns current track plus next N cloud tracks in order`() {
        val timeline = TestTimeline(
            listOf(
                mediaItem("navidrome://acc/1"),
                mediaItem("navidrome://acc/2"),
                mediaItem("navidrome://acc/3"),
                mediaItem("navidrome://acc/4"),
                mediaItem("navidrome://acc/5"),
            )
        )

        val window = collectPrecacheWindow(
            timeline = timeline,
            currentIndex = 1,
            repeatMode = Player.REPEAT_MODE_OFF,
            shuffleModeEnabled = false,
            circularQueuePlayback = false,
            aheadCount = 2,
        )

        assertThat(window.map(QueuedCloudTrack::uri)).containsExactly(
            "navidrome://acc/2",
            "navidrome://acc/3",
            "navidrome://acc/4",
        ).inOrder()
    }

    @Test
    fun `collectPrecacheWindow skips local and radio tracks, follows shuffle, and wraps on circular queue`() {
        val items = listOf(
            mediaItem("content://media/external/audio/media/1"),
            mediaItem("navidrome://acc/a"),
            mediaItem("https://radio.example/live"),
            mediaItem("jellyfin://b"),
            mediaItem("navidrome://acc/c"),
        )
        val timeline = TestTimeline(items, shuffleOrder = listOf(3, 0, 4, 2, 1))

        val shuffled = collectPrecacheWindow(
            timeline = timeline,
            currentIndex = 3,
            repeatMode = Player.REPEAT_MODE_OFF,
            shuffleModeEnabled = true,
            circularQueuePlayback = false,
            aheadCount = 2,
        )
        assertThat(shuffled.map(QueuedCloudTrack::uri)).containsExactly(
            "jellyfin://b",
            "navidrome://acc/c",
            "navidrome://acc/a",
        ).inOrder()

        // Circular queue wraps around the end without duplicating visited items.
        val circular = collectPrecacheWindow(
            timeline = TestTimeline(listOf(mediaItem("navidrome://acc/1"), mediaItem("navidrome://acc/2"))),
            currentIndex = 1,
            repeatMode = Player.REPEAT_MODE_OFF,
            shuffleModeEnabled = false,
            circularQueuePlayback = true,
            aheadCount = 5,
        )
        assertThat(circular.map(QueuedCloudTrack::uri)).containsExactly(
            "navidrome://acc/2",
            "navidrome://acc/1",
        ).inOrder()

        // REPEAT_MODE_ONE keeps only the current song with no infinite loop.
        val repeatOne = collectPrecacheWindow(
            timeline = timeline,
            currentIndex = 1,
            repeatMode = Player.REPEAT_MODE_ONE,
            shuffleModeEnabled = false,
            circularQueuePlayback = false,
            aheadCount = 3,
        )
        assertThat(repeatOne.map(QueuedCloudTrack::uri)).containsExactly("navidrome://acc/a")
    }

    @Test
    fun `coordinator pre-caches upcoming tracks sequentially when playing and skips when paused`() = runTest {
        val settingsFlow = MutableStateFlow(StreamCacheSettings(enabled = true, precacheAheadCount = 3))
        val cachedOrder = mutableListOf<Pair<String, Int>>()
        val cache = mockk<CloudStreamCache>(relaxed = true) {
            every { settings } returns settingsFlow
            every { canonicalSourceUri(any()) } answers { firstArg() }
            every { findAnyInFlight(any()) } returns null
            coEvery { precacheTrack(any(), any(), any()) } coAnswers {
                cachedOrder += firstArg<String>() to secondArg<Int>()
                PrecacheOutcome.CACHED
            }
        }
        val items = listOf(
            mediaItem("navidrome://acc/1"),
            mediaItem("navidrome://acc/2"),
            mediaItem("navidrome://acc/3"),
            mediaItem("navidrome://acc/4"),
        )
        var playWhenReadyState = false
        val player = mockk<Player>(relaxed = true) {
            every { currentTimeline } returns TestTimeline(items)
            every { currentMediaItemIndex } returns 0
            every { currentMediaItem } returns items[0]
            every { repeatMode } returns Player.REPEAT_MODE_OFF
            every { shuffleModeEnabled } returns false
            every { playWhenReady } answers { playWhenReadyState }
            every { playbackState } returns Player.STATE_READY
        }
        val engine = mockk<DualPlayerEngine>(relaxed = true) {
            every { masterPlayer } returns player
            every { circularQueuePlayback } returns false
        }

        val coordinator = StreamCacheCoordinator(
            cache = cache,
            connectivityManager = null,
            debounceMs = 100L,
            networkRecoveryDebounceMs = 50L,
        )
        coordinator.attach(engine, backgroundScope)
        advanceUntilIdle()

        // While paused, nothing is pre-cached even though the active window is tracked.
        assertThat(cachedOrder).isEmpty()
        verify { cache.updateActiveWindow(listOf("navidrome://acc/1", "navidrome://acc/2", "navidrome://acc/3", "navidrome://acc/4")) }

        // Once playback begins, upcoming tracks 2, 3, 4 are pre-cached in exact priority order.
        playWhenReadyState = true
        coordinator.schedulePrefetch(debounceMs = 100L)
        advanceTimeBy(150L)
        advanceUntilIdle()

        assertThat(cachedOrder).containsExactly(
            "navidrome://acc/2" to 1,
            "navidrome://acc/3" to 2,
            "navidrome://acc/4" to 3,
        ).inOrder()
        coordinator.detach()
    }

    @Test
    fun `coordinator awaits active Track 0 download before pre-caching Track 1 and skips permanent failures`() = runTest {
        val settingsFlow = MutableStateFlow(StreamCacheSettings(enabled = true, precacheAheadCount = 2))
        val track0Gate = CompletableDeferred<LiveStreamOutcome>()
        val track0Download = mockk<LiveStreamCacheDownload> {
            coEvery { awaitCompletion() } coAnswers { track0Gate.await() }
        }
        val events = mutableListOf<String>()
        val cache = mockk<CloudStreamCache>(relaxed = true) {
            every { settings } returns settingsFlow
            every { canonicalSourceUri(any()) } answers { firstArg() }
            every { findAnyInFlight(StreamCacheStore.keyFor("navidrome://acc/1")) } returns track0Download
            coEvery { precacheTrack(any(), any(), any()) } coAnswers {
                val uri = firstArg<String>()
                events += uri
                if (uri == "navidrome://acc/2") PrecacheOutcome.PERMANENT_FAILURE else PrecacheOutcome.CACHED
            }
        }
        val items = listOf(
            mediaItem("navidrome://acc/1"),
            mediaItem("navidrome://acc/2"),
            mediaItem("navidrome://acc/3"),
        )
        val player = mockk<Player>(relaxed = true) {
            every { currentTimeline } returns TestTimeline(items)
            every { currentMediaItemIndex } returns 0
            every { currentMediaItem } returns items[0]
            every { repeatMode } returns Player.REPEAT_MODE_OFF
            every { shuffleModeEnabled } returns false
            every { playWhenReady } returns true
            every { playbackState } returns Player.STATE_READY
        }
        val engine = mockk<DualPlayerEngine>(relaxed = true) {
            every { masterPlayer } returns player
            every { circularQueuePlayback } returns false
        }

        val coordinator = StreamCacheCoordinator(
            cache = cache,
            connectivityManager = null,
            debounceMs = 0L,
            networkRecoveryDebounceMs = 0L,
        )
        coordinator.attach(engine, backgroundScope)
        runCurrent()

        // Track +1 must wait until Track 0's live download finishes.
        assertThat(events).isEmpty()

        track0Gate.complete(LiveStreamOutcome.NotCacheable("done"))
        runCurrent()

        // Track 2 fails permanently (e.g. 404), and coordinator continues on to cache Track 3.
        assertThat(events).containsExactly("navidrome://acc/2", "navidrome://acc/3").inOrder()

        // A subsequent pass remembers Track 2 as permanently failed and does not hammer it again.
        events.clear()
        coordinator.schedulePrefetch(debounceMs = 0L)
        runCurrent()
        assertThat(events).containsExactly("navidrome://acc/3")
        coVerify(exactly = 1) { cache.precacheTrack("navidrome://acc/2", any(), any()) }
        coordinator.detach()
    }

    @Test
    fun `network callback resumes pre-caching after dead zone or switch to Wi-Fi without churning on signal changes`() =
        runTest {
            val settingsFlow = MutableStateFlow(StreamCacheSettings(enabled = true, precacheAheadCount = 1))
            var isMetered = true
            val precacheCalls = mutableListOf<String>()
            val cache = mockk<CloudStreamCache>(relaxed = true) {
                every { settings } returns settingsFlow
                every { canonicalSourceUri(any()) } answers { firstArg() }
                every { findAnyInFlight(any()) } returns null
                coEvery { precacheTrack(any(), any(), any()) } coAnswers {
                    precacheCalls += firstArg<String>()
                    if (isMetered) PrecacheOutcome.SKIPPED_METERED else PrecacheOutcome.CACHED
                }
            }
            val items = listOf(mediaItem("navidrome://acc/1"), mediaItem("navidrome://acc/2"))
            val player = mockk<Player>(relaxed = true) {
                every { currentTimeline } returns TestTimeline(items)
                every { currentMediaItemIndex } returns 0
                every { currentMediaItem } returns items[0]
                every { repeatMode } returns Player.REPEAT_MODE_OFF
                every { shuffleModeEnabled } returns false
                every { playWhenReady } returns true
                every { playbackState } returns Player.STATE_READY
            }
            val engine = mockk<DualPlayerEngine>(relaxed = true) {
                every { masterPlayer } returns player
                every { circularQueuePlayback } returns false
            }

            val network = mockk<android.net.Network>()
            fun caps(validated: Boolean, unmetered: Boolean): android.net.NetworkCapabilities = mockk {
                every { hasCapability(android.net.NetworkCapabilities.NET_CAPABILITY_INTERNET) } returns validated
                every { hasCapability(android.net.NetworkCapabilities.NET_CAPABILITY_VALIDATED) } returns validated
                every { hasCapability(android.net.NetworkCapabilities.NET_CAPABILITY_NOT_METERED) } returns unmetered
            }

            var activeNet: android.net.Network? = network
            var registeredCallback: android.net.ConnectivityManager.NetworkCallback? = null
            val cm = mockk<android.net.ConnectivityManager>(relaxed = true) {
                every { activeNetwork } answers { activeNet }
                every { getNetworkCapabilities(any()) } answers { caps(validated = true, unmetered = false) }
                every { registerDefaultNetworkCallback(any()) } answers {
                    registeredCallback = firstArg()
                }
            }

            val coordinator = StreamCacheCoordinator(
                cache = cache,
                connectivityManager = cm,
                debounceMs = 0L,
                networkRecoveryDebounceMs = 0L,
            )
            coordinator.attach(engine, backgroundScope)
            runCurrent()
            assertThat(precacheCalls).hasSize(1)

            // Routine signal-strength update on the same metered cellular network must NOT re-trigger prefetch.
            registeredCallback!!.onCapabilitiesChanged(network, caps(validated = true, unmetered = false))
            runCurrent()
            assertThat(precacheCalls).hasSize(1)

            // Switching from cellular (metered) to Wi-Fi (unmetered) wakes pre-caching immediately.
            isMetered = false
            registeredCallback!!.onCapabilitiesChanged(network, caps(validated = true, unmetered = true))
            runCurrent()
            assertThat(precacheCalls).hasSize(2)

            // Entering a tunnel (onLost) then regaining connectivity wakes pre-caching again.
            activeNet = null
            registeredCallback!!.onLost(network)
            runCurrent()
            activeNet = network
            registeredCallback!!.onAvailable(network)
            runCurrent()
            assertThat(precacheCalls).hasSize(3)

            coordinator.detach()
        }
}
