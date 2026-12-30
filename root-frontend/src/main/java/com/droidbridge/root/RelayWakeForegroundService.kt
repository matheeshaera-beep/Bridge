package com.droidbridge.root

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject

/**
 * Short-lived foreground service started on an FCM wake push.
 *
 * Posting a brief, quiet foreground notification during the active 3-minute relay session ensures
 * Android never classifies high-priority FCM wakes as silent background abuse and never demotes
 * future pushes during Doze. As soon as `droidbridged` reports `push_relay_state == "sleeping"`,
 * this service stops itself and removes the notification so idle battery usage returns to 0 mAh.
 */
class RelayWakeForegroundService : Service() {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var monitorJob: Job? = null

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        ensureNotificationChannel()
        val notification = buildNotification()
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            startForeground(
                NOTIFICATION_ID,
                notification,
                ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE,
            )
        } else {
            startForeground(NOTIFICATION_ID, notification)
        }

        val app = application as? RootApplication
        val connection = app?.graph?.connection
        if (connection == null) {
            stopAndRemove()
            return START_NOT_STICKY
        }

        monitorJob?.cancel()
        monitorJob = scope.launch {
            runCatching {
                connection.connections("remote_wake_relay", JsonObject(emptyMap()))
            }
            // Wait briefly for the WebSocket to transition out of sleeping, then watch until
            // droidbridged returns to sleeping after the 3-minute idle timeout.
            delay(INITIAL_GRACE_MS)
            val deadlineMs = System.currentTimeMillis() + MAX_FOREGROUND_MS
            while (System.currentTimeMillis() < deadlineMs) {
                val reply = runCatching {
                    connection.connections("remote_settings", JsonObject(emptyMap()))
                }.getOrNull()
                val relayState = reply?.let { raw ->
                    runCatching {
                        (Json.parseToJsonElement(raw).jsonObject["push_relay_state"] as? JsonPrimitive)?.contentOrNull
                    }.getOrNull()
                }
                if (relayState == null || relayState == "sleeping") {
                    break
                }
                delay(POLL_SLEEP_MS)
            }
            stopAndRemove()
        }
        return START_NOT_STICKY
    }

    override fun onDestroy() {
        monitorJob?.cancel()
        scope.cancel()
        super.onDestroy()
    }

    private fun stopAndRemove() {
        stopForeground(STOP_FOREGROUND_REMOVE)
        stopSelf()
    }

    private fun ensureNotificationChannel() {
        val manager = getSystemService(NotificationManager::class.java) ?: return
        if (manager.getNotificationChannel(CHANNEL_ID) != null) return
        val channel = NotificationChannel(
            CHANNEL_ID,
            "Remote Wake Session",
            NotificationManager.IMPORTANCE_MIN,
        ).apply {
            description = "Shown briefly while DroidBridge handles a woken remote MCP session."
            setShowBadge(false)
        }
        manager.createNotificationChannel(channel)
    }

    private fun buildNotification(): Notification =
        NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_sys_data_bluetooth)
            .setContentTitle("DroidBridge remote session active")
            .setContentText("Auto-sleeps after 3 minutes of inactivity")
            .setOngoing(true)
            .setSilent(true)
            .setPriority(NotificationCompat.PRIORITY_MIN)
            .build()

    companion object {
        private const val CHANNEL_ID = "droidbridge_remote_wake"
        private const val NOTIFICATION_ID = 4109
        private const val INITIAL_GRACE_MS = 5_000L
        private const val POLL_SLEEP_MS = 10_000L
        private const val MAX_FOREGROUND_MS = 30 * 60_000L

        fun start(context: Context) {
            val intent = Intent(context, RelayWakeForegroundService::class.java)
            ContextCompat.startForegroundService(context, intent)
        }
    }
}
