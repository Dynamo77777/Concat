package app.concat.editor.mcp

import android.content.Context
import androidx.core.content.ContextCompat
import app.concat.editor.engine.EngineBridge
import app.concat.editor.engine.McpStatus
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.File

data class McpUiState(
    val supported: Boolean = true,
    val running: Boolean = false,
    val port: Int = 7421,
    val allowLan: Boolean = false,
    val address: String = "127.0.0.1",
    val url: String = "",
    val token: String = "",
    val activeConnections: Int = 0,
    val connected: Boolean = false,
    val activeSessions: Int = 0,
    val totalRequests: Long = 0L,
    val authFailures: Long = 0L,
    val lastClient: String = "",
    val lastSeenMs: Long = 0L,
    val lastAuthError: String = "",
    val lastAuthErrorMs: Long = 0L,
    val error: String? = null,
)

class McpManager(
    private val context: Context,
    private val engine: EngineBridge,
    private val projectsDir: File,
    private val scope: CoroutineScope,
) {
    private val prefs = context.getSharedPreferences("app.concat.editor.mcp", Context.MODE_PRIVATE)
    private var pollJob: Job? = null

    private val _state = MutableStateFlow(
        McpUiState(
            port = prefs.getInt(KEY_PORT, 7421),
            allowLan = prefs.getBoolean(KEY_ALLOW_LAN, false),
            token = prefs.getString(KEY_TOKEN, "") ?: "",
        )
    )
    val state: StateFlow<McpUiState> = _state

    fun start(port: Int = _state.value.port, allowLan: Boolean = _state.value.allowLan) {
        scope.launch {
            try {
                val token = prefs.getString(KEY_TOKEN, null)?.ifBlank { null }
                val status = withContext(Dispatchers.Default) {
                    engine.startMcpServer(
                        port = port,
                        allowLan = allowLan,
                        token = token,
                        writableRoots = writableRoots(),
                    )
                }
                prefs.edit()
                    .putBoolean(KEY_ENABLED, true)
                    .putInt(KEY_PORT, status.port)
                    .putBoolean(KEY_ALLOW_LAN, allowLan)
                    .putString(KEY_TOKEN, status.token)
                    .apply()
                _state.value = status.toUiState(allowLan = allowLan, error = null)
                ContextCompat.startForegroundService(context, McpService.intent(context))
                startPolling()
            } catch (e: Exception) {
                stopPolling()
                _state.value = _state.value.copy(
                    running = false,
                    port = port,
                    allowLan = allowLan,
                    error = e.message ?: e.toString(),
                )
            }
        }
    }

    fun stop() {
        stopPolling()
        scope.launch {
            try {
                withContext(Dispatchers.Default) { engine.stopMcpServer() }
                prefs.edit().putBoolean(KEY_ENABLED, false).apply()
                _state.value = _state.value.copy(
                    running = false,
                    activeConnections = 0,
                    url = "",
                    connected = false,
                    activeSessions = 0,
                    totalRequests = 0L,
                    authFailures = 0L,
                    lastClient = "",
                    lastSeenMs = 0L,
                    lastAuthError = "",
                    lastAuthErrorMs = 0L,
                    error = null,
                )
            } catch (e: Exception) {
                _state.value = _state.value.copy(error = e.message ?: e.toString())
            } finally {
                context.stopService(McpService.intent(context))
                refreshStatus()
            }
        }
    }

    fun rotateToken() {
        scope.launch {
            try {
                val token = withContext(Dispatchers.Default) { engine.rotateMcpToken() }
                prefs.edit().putString(KEY_TOKEN, token).apply()
                _state.value = _state.value.copy(token = token, error = null)
                // refresh to get updated URL/token echo
                refreshStatus()
            } catch (e: Exception) {
                _state.value = _state.value.copy(error = e.message ?: e.toString())
            }
        }
    }

    fun refreshStatus() {
        scope.launch { refresh() }
    }

    private suspend fun refresh() {
        try {
            val status = withContext(Dispatchers.Default) { engine.mcpServerStatus() }
            val allowLan = prefs.getBoolean(KEY_ALLOW_LAN, _state.value.allowLan)
            if (status.token.isNotBlank()) {
                prefs.edit().putString(KEY_TOKEN, status.token).apply()
            }
            _state.value = status.toUiState(allowLan = allowLan, error = _state.value.error)
            if (!status.running) {
                stopPolling()
                context.stopService(McpService.intent(context))
            }
        } catch (e: Exception) {
            // Keep previous state but surface error; unsupported engines report via status.
            _state.value = _state.value.copy(error = e.message ?: e.toString())
        }
    }

    private fun startPolling() {
        stopPolling()
        pollJob = scope.launch {
            while (isActive) {
                delay(POLL_INTERVAL_MS)
                refresh()
            }
        }
    }

    private fun stopPolling() {
        pollJob?.cancel()
        pollJob = null
    }

    fun restoreIfEnabled() {
        if (!prefs.getBoolean(KEY_ENABLED, false)) {
            refreshStatus()
            return
        }
        val port = prefs.getInt(KEY_PORT, 7421)
        val allowLan = prefs.getBoolean(KEY_ALLOW_LAN, false)
        start(port = port, allowLan = allowLan)
    }

    fun setAllowLan(allowLan: Boolean) {
        prefs.edit().putBoolean(KEY_ALLOW_LAN, allowLan).apply()
        _state.value = _state.value.copy(allowLan = allowLan)
    }

    fun dismissError() {
        _state.value = _state.value.copy(error = null)
    }

    private fun writableRoots(): List<String> = listOf(
        projectsDir.absolutePath,
        context.filesDir.absolutePath,
        context.cacheDir.absolutePath,
    )

    private fun McpStatus.toUiState(allowLan: Boolean, error: String?): McpUiState = McpUiState(
        supported = supported,
        running = running,
        port = if (port > 0) port else _state.value.port,
        allowLan = allowLan,
        address = address,
        url = url,
        token = token,
        activeConnections = activeConnections,
        connected = connected,
        activeSessions = activeSessions,
        totalRequests = totalRequests,
        authFailures = authFailures,
        lastClient = lastClient,
        lastSeenMs = lastSeenMs,
        lastAuthError = lastAuthError,
        lastAuthErrorMs = lastAuthErrorMs,
        error = error,
    )

    companion object {
        private const val KEY_ENABLED = "enabled"
        private const val KEY_PORT = "port"
        private const val KEY_ALLOW_LAN = "allowLan"
        private const val KEY_TOKEN = "token"
        private const val POLL_INTERVAL_MS = 1500L
    }
}
