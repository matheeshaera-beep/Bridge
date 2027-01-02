package com.droidbridge.root

import android.content.Context
import com.google.firebase.FirebaseApp
import com.google.firebase.FirebaseOptions
import com.google.firebase.messaging.FirebaseMessaging
import com.google.firebase.messaging.FirebaseMessagingService
import com.google.firebase.messaging.RemoteMessage
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/**
 * Receives FCM token refreshes and high-priority wake pushes for Wake-on-Push remote access.
 */
class DroidBridgeFirebaseMessagingService : FirebaseMessagingService() {
    override fun onNewToken(token: String) {
        super.onNewToken(token)
        FcmBootstrap.registerTokenWithDaemon(applicationContext, token)
    }

    override fun onMessageReceived(message: RemoteMessage) {
        super.onMessageReceived(message)
        if (message.data["type"] == FcmWakeReceiver.WAKE_MESSAGE_TYPE) {
            RelayWakeForegroundService.start(applicationContext)
        }
    }
}

/**
 * Programmatically initializes Firebase from BuildConfig fields parsed out of `google-services.json`
 * at build time (no Gradle plugin required, and cleanly a no-op when `google-services.json` is
 * absent) and forwards the current FCM registration token to `droidbridged`.
 */
object FcmBootstrap {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val retryDelaysMs = longArrayOf(0L, 2_000L, 5_000L, 10_000L, 20_000L)

    fun initAndRegister(application: RootApplication) {
        val appId = BuildConfig.FCM_APP_ID
        val apiKey = BuildConfig.FCM_API_KEY
        val senderId = BuildConfig.FCM_SENDER_ID
        val projectId = BuildConfig.FCM_PROJECT_ID
        if (appId.isEmpty() || apiKey.isEmpty() || senderId.isEmpty() || projectId.isEmpty()) {
            return
        }
        runCatching {
            if (FirebaseApp.getApps(application).isEmpty()) {
                val options = FirebaseOptions.Builder()
                    .setApplicationId(appId)
                    .setApiKey(apiKey)
                    .setGcmSenderId(senderId)
                    .setProjectId(projectId)
                    .build()
                FirebaseApp.initializeApp(application, options)
            }
            FirebaseMessaging.getInstance().token.addOnSuccessListener { token ->
                registerTokenWithDaemon(application, token)
            }
        }
    }

    fun registerTokenWithDaemon(context: Context, rawToken: String) {
        val token = rawToken.trim()
        if (token.isEmpty()) return
        val app = context.applicationContext as? RootApplication ?: return
        scope.launch {
            for (delayMs in retryDelaysMs) {
                if (delayMs > 0L) delay(delayMs)
                val ok = runCatching {
                    app.graph.connection.connections(
                        "remote_register_fcm_token",
                        buildJsonObject { put("fcm_token", token) },
                    )
                }.isSuccess
                if (ok) break
            }
        }
    }
}
