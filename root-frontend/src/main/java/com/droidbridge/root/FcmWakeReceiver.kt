package com.droidbridge.root

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/**
 * Receives high-priority FCM wake broadcasts (`com.google.android.c2dm.intent.RECEIVE`) or local
 * wake/token-registration intents, starts [RelayWakeForegroundService], and hands off to
 * `droidbridged`.
 */
class FcmWakeReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        when (intent.action) {
            ACTION_C2DM_RECEIVE -> {
                val type = intent.getStringExtra("type")
                if (type == WAKE_MESSAGE_TYPE) {
                    RelayWakeForegroundService.start(context)
                }
            }
            ACTION_WAKE_RELAY -> {
                RelayWakeForegroundService.start(context)
            }
            ACTION_REGISTER_FCM_TOKEN -> {
                val token = intent.getStringExtra(EXTRA_FCM_TOKEN)?.trim().orEmpty()
                if (token.isNotEmpty()) {
                    val pending = goAsync()
                    val app = context.applicationContext as? RootApplication
                    CoroutineScope(Dispatchers.IO).launch {
                        try {
                            app?.graph?.connection?.connections(
                                "remote_register_fcm_token",
                                buildJsonObject { put("fcm_token", token) },
                            )
                        } catch (_: Exception) {
                            // Ignore if daemon is not reachable yet.
                        } finally {
                            pending.finish()
                        }
                    }
                }
            }
        }
    }

    companion object {
        const val ACTION_C2DM_RECEIVE = "com.google.android.c2dm.intent.RECEIVE"
        const val ACTION_WAKE_RELAY = "com.droidbridge.root.ACTION_WAKE_RELAY"
        const val ACTION_REGISTER_FCM_TOKEN = "com.droidbridge.root.ACTION_REGISTER_FCM_TOKEN"
        const val EXTRA_FCM_TOKEN = "fcm_token"
        const val WAKE_MESSAGE_TYPE = "droidbridge_wake"
    }
}
