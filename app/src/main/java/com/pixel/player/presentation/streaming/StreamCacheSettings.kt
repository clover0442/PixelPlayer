package com.pixel.player.presentation.streaming

import android.text.format.Formatter
import android.widget.Toast
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.automirrored.rounded.QueueMusic
import androidx.compose.material.icons.rounded.Cached
import androidx.compose.material.icons.rounded.DeleteSweep
import androidx.compose.material.icons.rounded.Storage
import androidx.compose.material.icons.rounded.Wifi
import androidx.compose.material3.Icon
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.LocalResources
import androidx.compose.ui.res.pluralStringResource
import androidx.compose.ui.res.stringResource
import androidx.hilt.lifecycle.viewmodel.compose.hiltViewModel
import androidx.lifecycle.ViewModel
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import androidx.lifecycle.viewModelScope
import com.pixel.player.R
import com.pixel.player.data.preferences.StreamCachePreferences
import com.pixel.player.data.preferences.StreamCacheSettings
import com.pixel.player.data.stream.cache.CloudStreamCache
import com.pixel.player.data.stream.cache.StreamCacheStats
import com.pixel.player.presentation.components.AppAlertDialog
import com.pixel.player.presentation.screens.SettingsItem
import com.pixel.player.presentation.screens.SwitchSettingItem
import com.pixel.player.presentation.screens.ThemeSelectorItem
import com.pixel.player.presentation.settings.search.settingHighlight
import dagger.hilt.android.lifecycle.HiltViewModel
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import javax.inject.Inject

@HiltViewModel
class StreamCacheSettingsViewModel @Inject constructor(
    private val preferences: StreamCachePreferences,
    private val streamCache: CloudStreamCache,
) : ViewModel() {
    val settings: StateFlow<StreamCacheSettings> = preferences.settings
    val stats: StateFlow<StreamCacheStats> = streamCache.stats

    fun refreshStats() {
        viewModelScope.launch { streamCache.refreshStats() }
    }

    fun setEnabled(enabled: Boolean) {
        viewModelScope.launch { preferences.setEnabled(enabled) }
    }

    fun setMaxSizeMb(sizeMb: Int) {
        viewModelScope.launch { preferences.setMaxSizeMb(sizeMb) }
    }

    fun setPrecacheAheadCount(count: Int) {
        viewModelScope.launch { preferences.setPrecacheAheadCount(count) }
    }

    fun setPrecacheWifiOnly(wifiOnly: Boolean) {
        viewModelScope.launch { preferences.setPrecacheWifiOnly(wifiOnly) }
    }

    fun clearCache() {
        viewModelScope.launch { streamCache.clear() }
    }
}

/** The rows for streaming playback caching and pre-caching ahead, placed in Playback settings. */
@Composable
fun StreamCacheSettings(highlightKey: String? = null) {
    val viewModel: StreamCacheSettingsViewModel = hiltViewModel()
    val settings by viewModel.settings.collectAsStateWithLifecycle()
    val stats by viewModel.stats.collectAsStateWithLifecycle()
    val context = LocalContext.current
    val resources = LocalResources.current
    val iconTint = MaterialTheme.colorScheme.secondary
    var confirmClear by rememberSaveable { mutableStateOf(false) }

    LaunchedEffect(viewModel) {
        viewModel.refreshStats()
    }

    if (confirmClear) {
        val clearedMessage = stringResource(R.string.stream_cache_cleared_toast)
        AppAlertDialog(
            onDismissRequest = { confirmClear = false },
            title = { Text(stringResource(R.string.stream_cache_clear_confirm_title)) },
            text = { Text(stringResource(R.string.stream_cache_clear_confirm_body)) },
            confirmButton = {
                TextButton(onClick = {
                    confirmClear = false
                    viewModel.clearCache()
                    Toast.makeText(context, clearedMessage, Toast.LENGTH_SHORT).show()
                }) {
                    Text(stringResource(R.string.stream_cache_clear_confirm_action))
                }
            },
            dismissButton = {
                TextButton(onClick = { confirmClear = false }) {
                    Text(stringResource(android.R.string.cancel))
                }
            },
        )
    }

    SwitchSettingItem(
        title = stringResource(R.string.stream_cache_enable_title),
        subtitle = stringResource(R.string.stream_cache_enable_subtitle),
        checked = settings.enabled,
        onCheckedChange = viewModel::setEnabled,
        leadingIcon = { Icon(Icons.Rounded.Cached, contentDescription = null, tint = iconTint) },
        modifier = Modifier.settingHighlight("item_playback_stream_cache", highlightKey),
    )

    if (settings.enabled) {
        val aheadOptions = StreamCacheSettings.PRECACHE_AHEAD_OPTIONS.associate { count ->
            count.toString() to if (count == 0) {
                resources.getString(R.string.stream_cache_precache_ahead_current_only)
            } else {
                resources.getQuantityString(R.plurals.stream_cache_precache_ahead_songs, count, count)
            }
        }
        ThemeSelectorItem(
            label = stringResource(R.string.stream_cache_precache_ahead_title),
            description = stringResource(R.string.stream_cache_precache_ahead_desc),
            options = aheadOptions,
            selectedKey = settings.precacheAheadCount.toString(),
            onSelectionChanged = { key -> key.toIntOrNull()?.let(viewModel::setPrecacheAheadCount) },
            leadingIcon = { Icon(Icons.AutoMirrored.Rounded.QueueMusic, contentDescription = null, tint = iconTint) },
            modifier = Modifier.settingHighlight("item_playback_stream_cache_ahead", highlightKey),
        )

        val sizeOptions = StreamCacheSettings.MAX_SIZE_MB_OPTIONS.associate { sizeMb ->
            sizeMb.toString() to Formatter.formatShortFileSize(
                context,
                sizeMb.toLong() * StreamCacheSettings.BYTES_PER_MB,
            )
        }
        ThemeSelectorItem(
            label = stringResource(R.string.stream_cache_max_size_title),
            description = stringResource(R.string.stream_cache_max_size_desc),
            options = sizeOptions,
            selectedKey = settings.maxSizeMb.toString(),
            onSelectionChanged = { key -> key.toIntOrNull()?.let(viewModel::setMaxSizeMb) },
            leadingIcon = { Icon(Icons.Rounded.Storage, contentDescription = null, tint = iconTint) },
            modifier = Modifier.settingHighlight("item_playback_stream_cache_size", highlightKey),
        )

        if (settings.precacheAheadCount > 0) {
            SwitchSettingItem(
                title = stringResource(R.string.stream_cache_wifi_only_title),
                subtitle = stringResource(R.string.stream_cache_wifi_only_subtitle),
                checked = settings.precacheWifiOnly,
                onCheckedChange = viewModel::setPrecacheWifiOnly,
                leadingIcon = { Icon(Icons.Rounded.Wifi, contentDescription = null, tint = iconTint) },
                modifier = Modifier.settingHighlight("item_playback_stream_cache_wifi_only", highlightKey),
            )
        }
    }

    if (settings.enabled || stats.entryCount > 0) {
        val clearSubtitle = if (stats.entryCount == 0) {
            stringResource(R.string.stream_cache_clear_empty)
        } else {
            pluralStringResource(
                R.plurals.stream_cache_clear_usage,
                stats.entryCount,
                Formatter.formatShortFileSize(context, stats.totalBytes),
                stats.entryCount,
            )
        }
        SettingsItem(
            title = stringResource(R.string.stream_cache_clear_title),
            subtitle = clearSubtitle,
            leadingIcon = { Icon(Icons.Rounded.DeleteSweep, contentDescription = null, tint = iconTint) },
            modifier = Modifier.settingHighlight("item_playback_stream_cache_clear", highlightKey),
            onClick = {
                if (stats.entryCount > 0) confirmClear = true
            },
        )
    }
}
