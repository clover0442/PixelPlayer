package com.pixel.player.data.navidrome

import com.google.common.truth.Truth.assertThat
import com.pixel.player.data.jellyfin.JellyfinRepository
import com.pixel.player.data.navidrome.model.NavidromeAuthMethod
import com.pixel.player.data.navidrome.playback.ActiveNetworkMeteredState
import com.pixel.player.data.navidrome.playback.NavidromeStreamFormat
import com.pixel.player.data.navidrome.playback.NavidromeStreamProfileSelector
import com.pixel.player.data.navidrome.playback.NavidromeTranscodeProfile
import com.pixel.player.data.navidrome.playback.SubsonicStreamParams
import com.pixel.player.data.network.navidrome.NavidromeApiService
import com.pixel.player.data.offline.CloudOfflineRepository
import com.pixel.player.data.preferences.StreamCachePreferences
import com.pixel.player.data.preferences.StreamCacheSettings
import com.pixel.player.data.stream.cache.CloudStreamCache
import com.pixel.player.data.stream.cache.StreamCacheStore
import dagger.Lazy
import io.mockk.coEvery
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.runBlocking
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody.Companion.asResponseBody
import okio.Buffer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.File
import java.util.concurrent.CopyOnWriteArrayList

class NavidromeStreamCacheProxyTest {

    @TempDir
    lateinit var tempDir: File

    private val testScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    @AfterEach
    fun tearDown() {
        testScope.cancel()
    }

    @Test
    fun `transcoded Navidrome stream caches exact unpadded audio while preserving estimated length and seeking`() =
        runBlocking {
            val accountId = "0123456789abcdef"
            val songId = "track-42"
            val rawTranscode = ByteArray(200_000) { 1 }
            val requests = CopyOnWriteArrayList<okhttp3.HttpUrl>()
            val upstreamClient = OkHttpClient.Builder()
                .addInterceptor { chain ->
                    val url = chain.request().url
                    requests += url
                    val body = Buffer().write(rawTranscode).asResponseBody(null, -1L)
                    Response.Builder()
                        .request(chain.request())
                        .protocol(Protocol.HTTP_1_1)
                        .code(200)
                        .message("OK")
                        .header("Content-Type", "audio/mpeg")
                        .header("Accept-Ranges", "none")
                        .header("X-Content-Duration", "60")
                        .body(body)
                        .build()
                }
                .build()

            val api = mockk<NavidromeApiService> {
                every { activeAuthMethod } returns NavidromeAuthMethod.TOKEN
                every { supports(any(), any()) } returns true
            }
            val repository = mockk<NavidromeRepository> {
                every { isLoggedIn } returns true
                every { this@mockk.api } returns api
                every { serverUrl } returns "https://server-a.example"
                every { getStreamUrl(any(), any()) } answers {
                    val id = firstArg<String>()
                    val params = secondArg<SubsonicStreamParams>()
                    "https://server-a.example/rest/stream.view?id=$id&format=${params.format}" +
                        params.timeOffsetSeconds?.let { "&timeOffset=$it" }.orEmpty()
                }
                coEvery { cachedSong(any()) } returns null
            }
            val accounts = mockk<NavidromeAccounts> {
                every { this@mockk.get(accountId) } returns repository
            }
            val profile = NavidromeTranscodeProfile(NavidromeStreamFormat.MP3, 128)
            val profileSelector = mockk<NavidromeStreamProfileSelector> {
                coEvery { streamProfile(api) } returns profile
            }
            val store = StreamCacheStore(
                directory = tempDir.resolve("navidrome-cache"),
                usableBytes = { 10L * 1024L * 1024L * 1024L },
            )
            val cache = CloudStreamCache(
                store = store,
                preferences = mockk<StreamCachePreferences> {
                    every { settings } returns MutableStateFlow(StreamCacheSettings(enabled = true, maxSizeMb = 250))
                },
                offlineRepository = Lazy { mockk<CloudOfflineRepository>(relaxed = true) },
                navidromeAccounts = Lazy { accounts },
                navidromeAccountStore = Lazy { mockk<NavidromeAccountStore> { every { legacyAccountId } returns null } },
                navidromeProfileSelector = Lazy { profileSelector },
                jellyfinRepository = Lazy { mockk<JellyfinRepository>(relaxed = true) },
                networkMeteredState = mockk<ActiveNetworkMeteredState> { every { isMetered() } returns true },
                baseOkHttpClient = Lazy { upstreamClient },
                coverWarmer = {},
                appScope = testScope,
                readerGraceMs = 500L,
            )

            val proxy = NavidromeStreamProxy(
                accounts = Lazy { accounts },
                profileSelector = profileSelector,
                okHttpClient = upstreamClient,
                streamCacheProvider = { cache },
            )
            try {
                check(proxy.ensureReady())
                val url = checkNotNull(proxy.getProxyUrl(NavidromeStreamKey(accountId, songId)))

                // Initial play gets the padded estimated stream with X-Content-Duration intact.
                val initial = OkHttpClient().newCall(Request.Builder().url(url).build()).execute().use { resp ->
                    assertThat(resp.code).isEqualTo(200)
                    assertThat(resp.header("X-Content-Duration")).isEqualTo("60.0")
                    resp.body.bytes()
                }
                assertThat(initial.count { it == 1.toByte() }).isEqualTo(rawTranscode.size)
                assertThat(initial.size).isGreaterThan(rawTranscode.size)
                assertThat(requests).hasSize(1)

                // Cache stores the EXACT UNPADDED transcoded MP3 file under variant "mp3-128".
                val canonicalUri = NavidromeSongUri.build(accountId, songId)
                var cached = cache.getCachedFile(canonicalUri, requiredVariant = "mp3-128")
                repeat(50) {
                    if (cached != null) return@repeat
                    delay(20)
                    cached = cache.getCachedFile(canonicalUri, requiredVariant = "mp3-128")
                }
                assertThat(cached).isNotNull()
                assertThat(cached!!.file.extension).isEqualTo("mp3")
                assertThat(cached!!.file.readBytes()).isEqualTo(rawTranscode)

                // Mid-song seek on the active Seekable session still issues a timeOffset restart.
                requests.clear()
                val seekResp = OkHttpClient().newCall(
                    Request.Builder().url(url).header("Range", "bytes=${16_000 * 30 + 4_000}-").build()
                ).execute().use { resp ->
                    assertThat(resp.code).isEqualTo(206)
                    resp.body.bytes()
                }
                assertThat(requests.single().queryParameter("timeOffset")).isEqualTo("30")
                assertThat(seekResp.count { it == 1.toByte() }).isEqualTo(rawTranscode.size - 4_000)
            } finally {
                proxy.stop()
            }
        }
}
