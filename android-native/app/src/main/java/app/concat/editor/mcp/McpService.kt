package app.concat.editor.mcp

import android.Manifest
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import androidx.core.app.NotificationManagerCompat
import androidx.core.app.ServiceCompat
import androidx.core.content.ContextCompat
import app.concat.editor.MainActivity
import app.concat.editor.R
import app.concat.editor.concat
import app.concat.editor.mcp.McpUiState
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch

/**
 * Keeps the process in the foreground while the MCP server listens, so
 * the system doesn't kill it in the background. Shows the server URL in
 * a notification with a Stop action.
 */
class McpService : Service() {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main.immediate)
    private var watching: Job? = null

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val mcp = concat.mcp
        if (intent?.action == ACTION_STOP) {
            mcp.stop()
            stopForegroundAndSelf()
            return START_NOT_STICKY
        }
        channel()
        val state = mcp.state.value
        startInForeground(buildNotification(state, state.running))
        if (watching == null) {
            watching = scope.launch {
                mcp.state.collect { s ->
                    if (!s.running) {
                        stopForegroundAndSelf()
                    } else {
                        notify(buildNotification(s, true))
                    }
                }
            }
        }
        return START_STICKY
    }

    override fun onDestroy() {
        scope.cancel()
        super.onDestroy()
    }

    private fun startInForeground(notification: Notification) {
        when {
            Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q ->
                startForeground(NOTIFICATION_ID, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
            else -> startForeground(NOTIFICATION_ID, notification)
        }
    }

    private fun stopForegroundAndSelf() {
        ServiceCompat.stopForeground(this, ServiceCompat.STOP_FOREGROUND_REMOVE)
        watching?.cancel()
        watching = null
        stopSelf()
    }

    private fun notify(notification: Notification) {
        val allowed = Build.VERSION.SDK_INT < 33 ||
            ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED
        if (allowed) NotificationManagerCompat.from(this).notify(NOTIFICATION_ID, notification)
    }

    private fun openApp(): PendingIntent = PendingIntent.getActivity(
        this, 0,
        Intent(this, MainActivity::class.java).addFlags(Intent.FLAG_ACTIVITY_SINGLE_TOP),
        PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
    )

    private fun stopAction(): PendingIntent = PendingIntent.getService(
        this, 1,
        Intent(this, McpService::class.java).setAction(ACTION_STOP),
        PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
    )

    private fun buildNotification(state: McpUiState, running: Boolean): Notification {
        val text = when {
            !running -> getString(R.string.phoneSettings_mcpStopped)
            state.connected -> "${getString(R.string.phoneSettings_mcpConnected)} · ${state.url}"
            else -> state.url.ifBlank { getString(R.string.phoneSettings_mcpServer) }
        }
        return NotificationCompat.Builder(this, CHANNEL)
            .setSmallIcon(android.R.drawable.stat_notify_sync)
            .setContentTitle(getString(R.string.phoneSettings_mcpServer))
            .setContentText(text)
            .setOngoing(running)
            .setOnlyAlertOnce(true)
            .setContentIntent(openApp())
            .addAction(android.R.drawable.ic_menu_close_clear_cancel, getString(R.string.phoneSettings_mcpStop), stopAction())
            .setForegroundServiceBehavior(NotificationCompat.FOREGROUND_SERVICE_IMMEDIATE)
            .build()
    }

    private fun channel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            getSystemService(NotificationManager::class.java).createNotificationChannel(
                NotificationChannel(CHANNEL, getString(R.string.phoneSettings_mcpServer), NotificationManager.IMPORTANCE_LOW),
            )
        }
    }

    companion object {
        const val ACTION_STOP = "app.concat.editor.mcp.STOP"
        private const val CHANNEL = "mcp"
        private const val NOTIFICATION_ID = 3

        fun intent(context: Context): Intent = Intent(context, McpService::class.java)
    }
}
