// SPDX-License-Identifier: AGPL-3.0-or-later
// SPDX-FileCopyrightText: 2026 Jareer Abdullah

package app.concat.editor.ui.settings

import android.app.Application
import android.content.ClipData
import android.app.Activity
import android.content.Context
import android.content.Intent
import androidx.activity.compose.BackHandler
import app.concat.editor.R
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.res.stringArrayResource
import androidx.compose.foundation.clickable
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.safeDrawingPadding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.text.input.VisualTransformation
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.core.content.FileProvider
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import androidx.lifecycle.viewModelScope
import androidx.lifecycle.viewmodel.compose.viewModel
import app.concat.editor.BuildConfig
import app.concat.editor.api.ModelInfo
import app.concat.editor.api.VersionInfo
import app.concat.editor.concat
import app.concat.editor.mcp.McpUiState
import app.concat.editor.models.sizeLabel
import app.concat.editor.ui.Palette
import app.concat.editor.ui.editor.ModelFacts
import app.concat.editor.ui.icons.ConcatIcons
import java.io.File
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch

class SettingsViewModel(application: Application) : AndroidViewModel(application) {
    private val app = application.concat
    val models = app.models
    val mcp = app.mcp
    val fake get() = app.api.engine.isFake
    private val _version = MutableStateFlow<VersionInfo?>(null)
    val version: StateFlow<VersionInfo?> = _version

    fun load() {
        models.refresh()
        mcp.refreshStatus()
        viewModelScope.launch {
            _version.value = try {
                app.api.version()
            } catch (_: Exception) {
                null
            }
        }
    }
}

/**
 * Settings: the speech models (download, delete) and what this build is.
 * There is no log to share: the API offers none, so the engine's lines go
 * to logcat only.
 */
@Composable
fun SettingsScreen(onBack: () -> Unit, model: SettingsViewModel = viewModel()) {
    val models by model.models.state.collectAsStateWithLifecycle()
    val version by model.version.collectAsStateWithLifecycle()
    var deleting by remember { mutableStateOf<ModelInfo?>(null) }
    LaunchedEffect(Unit) { model.load() }
    BackHandler(onBack = onBack)

    Column(Modifier.fillMaxSize().background(Palette.background).safeDrawingPadding()) {
        Row(Modifier.fillMaxWidth().height(52.dp).padding(horizontal = 4.dp), verticalAlignment = Alignment.CenterVertically) {
            IconButton(onClick = onBack) {
                Icon(ConcatIcons.ChevronLeft, contentDescription = stringResource(R.string.phoneCommon_back), tint = Palette.text)
            }
            Text(stringResource(R.string.common_settings), color = Palette.text, fontWeight = FontWeight.SemiBold, fontSize = 18.sp)
        }
        LazyColumn(
            Modifier.fillMaxSize().padding(horizontal = 16.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp),
        ) {
            item { Heading(stringResource(R.string.settings_language)) }
            item { LanguageRow() }
            item { Heading(stringResource(R.string.phoneSettings_captionsModels)) }
            items(models.info.transcribers, key = { "t-${it.id}" }) { info ->
                ModelRow(info, models.downloads[info.id]?.fraction, onDownload = { model.models.download(info) }, onDelete = { deleting = info })
            }
            item { Heading(stringResource(R.string.phoneSettings_readAloudModels)) }
            items(models.info.speech, key = { "s-${it.id}" }) { info ->
                ModelRow(info, models.downloads[info.id]?.fraction, onDownload = { model.models.download(info) }, onDelete = { deleting = info })
            }
            if (!models.loaded) item { Text(stringResource(R.string.phoneCommon_loading), color = Palette.muted, fontSize = 12.sp) }
            item { Heading(stringResource(R.string.phoneSettings_mcpServer)) }
            item { McpSection(model) }
            item { Heading(stringResource(R.string.settings_about)) }
            item {
                Column(
                    Modifier.fillMaxWidth().clip(RoundedCornerShape(12.dp)).background(Palette.surface).padding(12.dp),
                    verticalArrangement = Arrangement.spacedBy(4.dp),
                ) {
                    About(stringResource(R.string.phoneSettings_app), "${BuildConfig.VERSION_NAME} (${BuildConfig.VERSION_CODE})")
                    // What a bug report needs, kept off the screen: copied whole.
                    val context = LocalContext.current
                    var copied by remember { mutableStateOf(false) }
                    TextButton(onClick = {
                        val details = listOf(
                            "Concat ${BuildConfig.VERSION_NAME} (${BuildConfig.VERSION_CODE})",
                            "Engine ${version?.concat ?: "?"}, API ${version?.apiVersion ?: "?"}" + if (model.fake) ", in memory" else "",
                            "${android.os.Build.MANUFACTURER} ${android.os.Build.MODEL}, Android ${android.os.Build.VERSION.RELEASE} (API ${android.os.Build.VERSION.SDK_INT})",
                            "ABI ${android.os.Build.SUPPORTED_ABIS.firstOrNull() ?: "?"}",
                        ).joinToString("\n")
                        context.getSystemService(android.content.ClipboardManager::class.java)
                            .setPrimaryClip(ClipData.newPlainText("Concat", details))
                        copied = true
                    }) {
                        Text(stringResource(if (copied) R.string.phoneSettings_copied else R.string.phoneSettings_copyDetails))
                    }
                }
            }
            item {
                val context = LocalContext.current
                var noLog by remember { mutableStateOf(false) }
                OutlinedButton(onClick = { noLog = !shareLatestLog(context) }, modifier = Modifier.fillMaxWidth()) {
                    Text(stringResource(R.string.phoneSettings_shareLog))
                }
                if (noLog) Text(stringResource(R.string.phoneSettings_noLog), color = Palette.muted, fontSize = 12.sp)
            }
            item { Spacer(Modifier.height(24.dp)) }
        }
    }

    deleting?.let { info ->
        AlertDialog(
            onDismissRequest = { deleting = null },
            confirmButton = {
                TextButton(onClick = {
                    model.models.delete(info)
                    deleting = null
                }) { Text(stringResource(R.string.common_delete)) }
            },
            dismissButton = { TextButton(onClick = { deleting = null }) { Text(stringResource(R.string.phoneSettings_keep)) } },
            text = { Text(stringResource(R.string.phoneSettings_deleteModel, info.label, sizeLabel(info.sizeBytes))) },
        )
    }
    models.error?.let { message ->
        AlertDialog(
            onDismissRequest = model.models::dismissError,
            confirmButton = { TextButton(onClick = model.models::dismissError) { Text(stringResource(R.string.phoneCommon_ok)) } },
            text = { Text(message) },
        )
    }
}

/** The app's language: the phone's own, or one of the 27 Concat speaks. */
@Composable
private fun LanguageRow() {
    val context = LocalContext.current
    val activity = context as? Activity ?: return
    val tags = stringArrayResource(R.array.concat_language_tags)
    val names = stringArrayResource(R.array.concat_language_names)
    val phone = stringResource(R.string.settings_phoneLanguage)
    var choosing by remember { mutableStateOf(false) }
    val picked = AppLanguage.picked(context)
    val shown = picked?.let { tag -> tags.indexOfFirst { it.equals(tag, ignoreCase = true) }.takeIf { it >= 0 }?.let { names[it] } } ?: phone
    Row(
        Modifier.fillMaxWidth().clip(RoundedCornerShape(12.dp)).background(Palette.surface)
            .clickable { choosing = true }.padding(12.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        Text(shown, color = Palette.text, fontSize = 14.sp, modifier = Modifier.weight(1f))
        Icon(ConcatIcons.ChevronRight, contentDescription = null, tint = Palette.muted)
    }
    if (choosing) {
        AlertDialog(
            onDismissRequest = { choosing = false },
            confirmButton = {},
            title = { Text(stringResource(R.string.settings_language)) },
            text = {
                LazyColumn {
                    item { LanguageChoice(phone, picked == null) { choosing = false; AppLanguage.pick(activity, null) } }
                    items(tags.indices.toList()) { i ->
                        LanguageChoice(names[i], picked.equals(tags[i], ignoreCase = true)) {
                            choosing = false
                            AppLanguage.pick(activity, tags[i])
                        }
                    }
                }
            },
        )
    }
}

@Composable
private fun LanguageChoice(name: String, chosen: Boolean, onClick: () -> Unit) =
    Text(
        name,
        color = if (chosen) Palette.accent else Palette.text,
        fontSize = 15.sp,
        fontWeight = if (chosen) FontWeight.SemiBold else FontWeight.Normal,
        modifier = Modifier.fillMaxWidth().clickable(onClick = onClick).padding(vertical = 12.dp),
    )

@Composable
private fun Heading(text: String) =
    Text(text, color = Palette.muted, fontSize = 12.sp, fontWeight = FontWeight.SemiBold, modifier = Modifier.padding(top = 16.dp, bottom = 4.dp))

@Composable
private fun About(label: String, value: String) {
    Row {
        Text(label, color = Palette.muted, fontSize = 13.sp, modifier = Modifier.width(88.dp))
        Text(value, color = Palette.text, fontSize = 13.sp)
    }
}

@Composable
private fun ModelRow(info: ModelInfo, progress: Float?, onDownload: () -> Unit, onDelete: () -> Unit) {
    Column(Modifier.fillMaxWidth().clip(RoundedCornerShape(12.dp)).background(Palette.surface).padding(12.dp)) {
        Row(verticalAlignment = Alignment.CenterVertically) {
            Column(Modifier.weight(1f)) {
                Text(info.label, color = Palette.text, fontWeight = FontWeight.Medium)
                ModelFacts(info)
            }
            when {
                progress != null -> Text("${(progress * 100).toInt()}%", color = Palette.accent, fontSize = 12.sp)
                info.downloaded && info.sizeBytes > 0 -> OutlinedButton(onClick = onDelete) { Text(stringResource(R.string.common_delete)) }
                info.downloaded -> Text(stringResource(R.string.phoneSettings_ready), color = Palette.muted, fontSize = 12.sp)
                else -> OutlinedButton(onClick = onDownload) { Text(stringResource(R.string.settings_download)) }
            }
        }
        if (progress != null) {
            Spacer(Modifier.height(8.dp))
            LinearProgressIndicator(progress = { progress }, modifier = Modifier.fillMaxWidth())
        }
    }
}

/**
 * Hands this run's log - the newest file in the engine's log folder - to
 * the share sheet, for a bug report. False when there is none.
 */
private fun shareLatestLog(context: Context): Boolean {
    val folder = File(context.filesDir, "app.concat.editor/logs")
    val newest = folder.listFiles { file -> file.isFile && file.name.endsWith(".log") }
        ?.maxByOrNull { it.lastModified() }
        ?: return false
    val uri = FileProvider.getUriForFile(context, "${context.packageName}.files", newest)
    val send = Intent(Intent.ACTION_SEND)
        .setType("text/plain")
        .putExtra(Intent.EXTRA_STREAM, uri)
        .putExtra(Intent.EXTRA_SUBJECT, context.getString(R.string.phoneSettings_logSubject, newest.name))
        .addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
    // The chooser reads the file too, for its preview; the grant reaches
    // it through the clip.
    send.clipData = ClipData.newRawUri(newest.name, uri)
    context.startActivity(Intent.createChooser(send, context.getString(R.string.phoneSettings_shareLog)).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK))
    return true
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
private fun McpSection(model: SettingsViewModel) {
    val mcp by model.mcp.state.collectAsStateWithLifecycle()
    val context = LocalContext.current
    var portText by remember(mcp.port, mcp.running) { mutableStateOf(mcp.port.toString()) }
    var showToken by remember { mutableStateOf(false) }

    Column(
        Modifier.fillMaxWidth().clip(RoundedCornerShape(12.dp)).background(Palette.surface).padding(12.dp),
        verticalArrangement = Arrangement.spacedBy(10.dp),
    ) {
        Row(verticalAlignment = Alignment.CenterVertically) {
            Column(Modifier.weight(1f)) {
                Text(
                    if (mcp.running) stringResource(R.string.phoneSettings_mcpEnabled) else stringResource(R.string.phoneSettings_mcpDisabled),
                    color = Palette.text,
                    fontWeight = FontWeight.Medium,
                )
                val status = when {
                    !mcp.supported -> stringResource(R.string.phoneSettings_mcpUnavailable)
                    mcp.error != null -> mcp.error ?: ""
                    mcp.running -> stringResource(R.string.phoneSettings_mcpListening, mcp.url, mcp.activeConnections)
                    else -> stringResource(R.string.phoneSettings_mcpOff)
                }
                Text(status, color = if (mcp.error != null) Palette.danger else Palette.muted, fontSize = 12.sp)
            }
            Switch(
                checked = mcp.running,
                enabled = mcp.supported,
                onCheckedChange = { enabled ->
                    if (enabled) {
                        val port = portText.toIntOrNull()?.coerceIn(1, 65535) ?: mcp.port
                        model.mcp.start(port = port, allowLan = mcp.allowLan)
                    } else {
                        model.mcp.stop()
                    }
                },
            )
        }

        OutlinedTextField(
            value = portText,
            onValueChange = { value -> portText = value.filter { it.isDigit() }.take(5) },
            label = { Text(stringResource(R.string.phoneSettings_mcpPort)) },
            singleLine = true,
            enabled = !mcp.running,
            keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number),
            modifier = Modifier.fillMaxWidth(),
        )

        Row(verticalAlignment = Alignment.CenterVertically) {
            Column(Modifier.weight(1f)) {
                Text(stringResource(R.string.phoneSettings_mcpLan), color = Palette.text, fontSize = 14.sp)
                if (mcp.allowLan) {
                    Text(stringResource(R.string.settings_exposedAddressWarning), color = Palette.muted, fontSize = 11.sp)
                }
            }
            Switch(
                checked = mcp.allowLan,
                enabled = !mcp.running,
                onCheckedChange = { allow -> model.mcp.setAllowLan(allow) },
            )
        }

        if (mcp.running) {
            val dotColor = when {
                mcp.connected && mcp.lastAuthError.isEmpty() -> Palette.accent
                mcp.lastAuthError.isNotEmpty() -> Palette.danger
                else -> Palette.muted
            }
            val connectionLabel = when {
                mcp.lastAuthError.isNotEmpty() -> stringResource(R.string.phoneSettings_mcpAuthError)
                mcp.connected -> stringResource(R.string.phoneSettings_mcpConnected)
                else -> stringResource(R.string.phoneSettings_mcpWaiting)
            }
            val connectionDetail = when {
                mcp.lastAuthError.isNotEmpty() ->
                    stringResource(R.string.phoneSettings_mcpAuthFailures, mcp.authFailures)
                mcp.connected && mcp.lastClient.isNotEmpty() ->
                    stringResource(R.string.phoneSettings_mcpConnectedClient, mcp.lastClient, mcp.totalRequests)
                mcp.connected ->
                    stringResource(R.string.phoneSettings_mcpConnectedRequests, mcp.totalRequests)
                else -> null
            }
            Row(
                verticalAlignment = Alignment.CenterVertically,
                modifier = Modifier.fillMaxWidth().clip(RoundedCornerShape(8.dp)).background(Palette.raised).padding(10.dp),
            ) {
                Box(Modifier.size(10.dp).clip(CircleShape).background(dotColor))
                Spacer(Modifier.width(8.dp))
                Column(Modifier.weight(1f)) {
                    Text(connectionLabel, color = dotColor, fontWeight = FontWeight.Medium, fontSize = 13.sp)
                    connectionDetail?.let {
                        Text(it, color = Palette.muted, fontSize = 12.sp)
                    }
                }
            }

            Text(stringResource(R.string.phoneSettings_mcpAddress, mcp.url), color = Palette.text, fontSize = 12.sp)

            FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                OutlinedButton(onClick = { copyText(context, "MCP URL", mcp.url) }) {
                    Text(stringResource(R.string.phoneSettings_mcpCopyurl))
                }
                OutlinedButton(onClick = {
                    val config = mcpClientConfig(mcp.url, mcp.token)
                    copyText(context, "MCP config", config)
                }) {
                    Text(stringResource(R.string.phoneSettings_mcpCopyconfig))
                }
            }

            OutlinedTextField(
                value = mcp.token,
                onValueChange = {},
                readOnly = true,
                label = { Text(stringResource(R.string.phoneSettings_mcpToken)) },
                singleLine = true,
                visualTransformation = if (showToken) VisualTransformation.None else PasswordVisualTransformation(),
                modifier = Modifier.fillMaxWidth(),
            )
            FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                TextButton(onClick = { showToken = !showToken }) {
                    Text(stringResource(if (showToken) R.string.phoneSettings_mcpHidetoken else R.string.phoneSettings_mcpShowtoken))
                }
                TextButton(onClick = { copyText(context, "MCP token", mcp.token) }) {
                    Text(stringResource(R.string.phoneSettings_mcpCopytoken))
                }
                TextButton(onClick = { model.mcp.rotateToken() }) {
                    Text(stringResource(R.string.phoneSettings_mcpRotateToken))
                }
            }
        }

        mcp.error?.let { message ->
            Text(message, color = Palette.danger, fontSize = 12.sp)
            TextButton(onClick = model.mcp::dismissError) { Text(stringResource(R.string.phoneCommon_ok)) }
        }
    }
}

private fun copyText(context: Context, label: String, value: String) {
    context.getSystemService(android.content.ClipboardManager::class.java)
        .setPrimaryClip(ClipData.newPlainText(label, value))
}

private fun mcpClientConfig(url: String, token: String): String {
    val escapedUrl = url.replace("\\", "\\\\").replace("\"", "\\\"")
    val escapedToken = token.replace("\\", "\\\\").replace("\"", "\\\"")
    return """{"mcpServers":{"concat":{"type":"http","url":"$escapedUrl","headers":{"Authorization":"Bearer $escapedToken"}}}}"""
}
