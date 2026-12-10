```kotlin
package com.directbridge.app

import android.Manifest
import android.annotation.SuppressLint
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.PackageManager
import android.content.pm.ServiceInfo
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.wifi.WifiManager
import android.net.wifi.WpsInfo
import android.net.wifi.p2p.WifiP2pConfig
import android.net.wifi.p2p.WifiP2pDevice
import android.net.wifi.p2p.WifiP2pDeviceList
import android.net.wifi.p2p.WifiP2pGroup
import android.net.wifi.p2p.WifiP2pInfo
import android.net.wifi.p2p.WifiP2pManager
import android.os.Build
import android.os.Bundle
import android.os.IBinder
import android.os.Looper
import android.os.PowerManager
import androidx.activity.ComponentActivity
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.animation.core.*
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.isSystemInDarkTheme
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.rounded.*
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.scale
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.platform.LocalClipboardManager
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.OutputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.URI
import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

// ============================================================================
// DATA MODELS & APPROVAL STATE
// ============================================================================

enum class ClientApprovalStatus {
    PENDING,
    APPROVED,
    BLOCKED
}

data class DeviceAccessRecord(
    val ipAddress: String,
    val displayName: String,
    val status: ClientApprovalStatus,
    val lastSeen: Long = System.currentTimeMillis()
)

data class PeerDeviceUi(
    val deviceName: String,
    val deviceAddress: String,
    val status: Int,
    val statusLabel: String
)

data class ConnectedClientUi(
    val name: String,
    val address: String,
    val connectionType: String
)

data class BroadcastUiState(
    val isBroadcasting: Boolean = false,
    val isStarting: Boolean = false,
    val isScanningPeers: Boolean = false,
    val requireApproval: Boolean = true,
    val accessRecords: List<DeviceAccessRecord> = emptyList(),
    val discoveredPeers: List<PeerDeviceUi> = emptyList(),
    val connectedClients: List<ConnectedClientUi> = emptyList(),
    val joinedHostGateway: String? = null,
    val ssid: String = "Not Broadcasting",
    val passphrase: String = "••••••••",
    val gatewayIp: String = "192.168.49.1",
    val proxyPort: Int = 8282,
    val upstreamStatus: String = "Checking Upstream...",
    val activeTunnels: Int = 0,
    val bytesDownloaded: Long = 0L,
    val bytesUploaded: Long = 0L,
    val statusBanner: String = "Ready to broadcast phone network in background",
    val errorMessage: String? = null
)

// ============================================================================
// EMBEDDED HTTP / HTTPS PROXY ENGINE WITH HOST APPROVAL GATE
// ============================================================================

class LocalNetworkProxyServer(
    private val context: Context,
    private val port: Int = 8282,
    private val isApprovalRequired: () -> Boolean,
    private val onPendingClient: (String) -> Unit
) {
    private var serverSocket: ServerSocket? = null
    private var executor: ExecutorService? = null
    private val isRunning = AtomicBoolean(false)

    val activeConnections = AtomicInteger(0)
    val bytesDownloaded = AtomicLong(0L)
    val bytesUploaded = AtomicLong(0L)

    private val recentClientIps = ConcurrentHashMap<String, Long>()
    private val clientAccessMap = ConcurrentHashMap<String, ClientApprovalStatus>()

    fun getActiveClientIps(): List<String> {
        val cutoff = System.currentTimeMillis() - 60_000L
        recentClientIps.entries.removeIf { it.value < cutoff }
        return recentClientIps.keys().toList()
    }

    fun getAccessSnapshot(): Map<String, ClientApprovalStatus> = HashMap(clientAccessMap)

    fun approveIp(ip: String) {
        clientAccessMap[ip] = ClientApprovalStatus.APPROVED
    }

    fun blockIp(ip: String) {
        clientAccessMap[ip] = ClientApprovalStatus.BLOCKED
    }

    fun removeIp(ip: String) {
        clientAccessMap.remove(ip)
        recentClientIps.remove(ip)
    }

    fun start(onError: (String) -> Unit) {
        if (isRunning.getAndSet(true)) return
        executor = Executors.newCachedThreadPool()

        executor?.execute {
            try {
                val server = ServerSocket()
                server.reuseAddress = true
                server.bind(InetSocketAddress("0.0.0.0", port))
                serverSocket = server

                while (isRunning.get() && !server.isClosed) {
                    try {
                        val clientSocket = server.accept()
                        clientSocket.soTimeout = 45_000
                        clientSocket.tcpNoDelay = true
                        executor?.execute { handleClient(clientSocket) }
                    } catch (_: Exception) {
                    }
                }
            } catch (e: Exception) {
                if (isRunning.get()) {
                    onError("Proxy bind failed on port $port: ${e.localizedMessage}")
                }
            }
        }
    }

    fun stop() {
        isRunning.set(false)
        try {
            serverSocket?.close()
        } catch (_: Exception) {
        }
        serverSocket = null
        executor?.shutdownNow()
        executor = null
        activeConnections.set(0)
        recentClientIps.clear()
    }

    private fun createUpstreamSocket(host: String, targetPort: Int): Socket {
        val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
        val activeNetwork: Network? = cm.activeNetwork
        val socket = activeNetwork?.socketFactory?.createSocket() ?: Socket()
        socket.tcpNoDelay = true
        socket.soTimeout = 30_000
        socket.connect(InetSocketAddress(host, targetPort), 15_000)
        return socket
    }

    private fun checkOrAwaitApproval(clientIp: String): Boolean {
        if (!isApprovalRequired()) {
            clientAccessMap.putIfAbsent(clientIp, ClientApprovalStatus.APPROVED)
            return true
        }

        val currentStatus = clientAccessMap[clientIp]
        if (currentStatus == ClientApprovalStatus.APPROVED) return true
        if (currentStatus == ClientApprovalStatus.BLOCKED) return false

        val previous = clientAccessMap.putIfAbsent(clientIp, ClientApprovalStatus.PENDING)
        if (previous == null) {
            onPendingClient(clientIp)
        }

        val deadline = System.currentTimeMillis() + 45_000L
        while (isRunning.get() && System.currentTimeMillis() < deadline) {
            when (clientAccessMap[clientIp]) {
                ClientApprovalStatus.APPROVED -> return true
                ClientApprovalStatus.BLOCKED -> return false
                else -> Thread.sleep(250)
            }
        }
        return clientAccessMap[clientIp] == ClientApprovalStatus.APPROVED
    }

    private fun handleClient(clientSocket: Socket) {
        activeConnections.incrementAndGet()
        val clientIp = clientSocket.inetAddress?.hostAddress ?: "unknown"
        recentClientIps[clientIp] = System.currentTimeMillis()
        var remoteSocket: Socket? = null

        try {
            val clientIn = BufferedInputStream(clientSocket.getInputStream())
            val clientOut = BufferedOutputStream(clientSocket.getOutputStream())

            if (!checkOrAwaitApproval(clientIp)) {
                val denied = "HTTP/1.1 403 Forbidden\r\nContent-Type: text/plain\r\nContent-Length: 42\r\nConnection: close\r\n\r\nDirectBridge: Connection awaiting approval"
                clientOut.write(denied.toByteArray(StandardCharsets.ISO_8859_1))
                clientOut.flush()
                return
            }

            val headerBytes = readHttpHeaders(clientIn) ?: return
            val headerText = String(headerBytes, StandardCharsets.ISO_8859_1)
            val lines = headerText.split("\r\n")
            if (lines.isEmpty()) return

            val requestLineParts = lines[0].split(" ")
            if (requestLineParts.size < 3) return

            val method = requestLineParts[0].uppercase(Locale.US)
            val target = requestLineParts[1]
            val httpVersion = requestLineParts[2]

            if (method == "CONNECT") {
                val hostPort = target.split(":")
                val host = hostPort[0]
                val targetPort = hostPort.getOrNull(1)?.toIntOrNull() ?: 443

                remoteSocket = createUpstreamSocket(host, targetPort)

                val response = "$httpVersion 200 Connection Established\r\nProxy-Agent: DirectBridge/1.0\r\n\r\n"
                clientOut.write(response.toByteArray(StandardCharsets.ISO_8859_1))
                clientOut.flush()

                relayBidirectional(clientIn, clientOut, remoteSocket.getInputStream(), remoteSocket.getOutputStream())
            } else {
                val uri = URI(target)
                val host = uri.host ?: extractHostHeader(lines) ?: return
                val targetPort = if (uri.port != -1) uri.port else 80
                val path = buildString {
                    append(if (uri.rawPath.isNullOrEmpty()) "/" else uri.rawPath)
                    if (!uri.rawQuery.isNullOrEmpty()) {
                        append("?").append(uri.rawQuery)
                    }
                }

                remoteSocket = createUpstreamSocket(host, targetPort)
                val remoteOut = BufferedOutputStream(remoteSocket.getOutputStream())
                val remoteIn = BufferedInputStream(remoteSocket.getInputStream())

                val rewrittenHeaders = StringBuilder()
                rewrittenHeaders.append("$method $path $httpVersion\r\n")
                for (i in 1 until lines.size) {
                    val line = lines[i]
                    if (line.isEmpty()) break
                    if (line.startsWith("Proxy-Connection:", ignoreCase = true)) continue
                    rewrittenHeaders.append(line).append("\r\n")
                }
                rewrittenHeaders.append("Connection: close\r\n\r\n")

                val outBytes = rewrittenHeaders.toString().toByteArray(StandardCharsets.ISO_8859_1)
                remoteOut.write(outBytes)
                remoteOut.flush()
                bytesUploaded.addAndGet(outBytes.size.toLong())

                relayBidirectional(clientIn, clientOut, remoteIn, remoteOut)
            }
        } catch (_: Exception) {
        } finally {
            try {
                remoteSocket?.close()
            } catch (_: Exception) {
            }
            try {
                clientSocket.close()
            } catch (_: Exception) {
            }
            activeConnections.decrementAndGet()
        }
    }

    private fun readHttpHeaders(input: InputStream): ByteArray? {
        val buffer = ByteArrayOutputStream()
        var state = 0
        while (true) {
            val b = input.read()
            if (b == -1) return null
            buffer.write(b)
            when (state) {
                0 -> state = if (b == '\r'.code) 1 else 0
                1 -> state = if (b == '\n'.code) 2 else if (b == '\r'.code) 1 else 0
                2 -> state = if (b == '\r'.code) 3 else 0
                3 -> {
                    if (b == '\n'.code) {
                        return buffer.toByteArray()
                    } else {
                        state = 0
                    }
                }
            }
            if (buffer.size() > 32_768) return null
        }
    }

    private fun extractHostHeader(lines: List<String>): String? {
        for (line in lines) {
            if (line.startsWith("Host:", ignoreCase = true)) {
                return line.substringAfter(":").trim().substringBefore(":")
            }
        }
        return null
    }

    private fun relayBidirectional(
        clientIn: InputStream,
        clientOut: OutputStream,
        remoteIn: InputStream,
        remoteOut: OutputStream
    ) {
        val uploadJob = executor?.submit {
            val buf = ByteArray(16_384)
            try {
                while (true) {
                    val read = clientIn.read(buf)
                    if (read == -1) break
                    remoteOut.write(buf, 0, read)
                    remoteOut.flush()
                    bytesUploaded.addAndGet(read.toLong())
                }
            } catch (_: Exception) {
            }
        }

        val buf = ByteArray(16_384)
        try {
            while (true) {
                val read = remoteIn.read(buf)
                if (read == -1) break
                clientOut.write(buf, 0, read)
                clientOut.flush()
                bytesDownloaded.addAndGet(read.toLong())
            }
        } catch (_: Exception) {
        } finally {
            uploadJob?.cancel(true)
        }
    }
}

// ============================================================================
// SINGLETON CONTROLLER & FOREGROUND SERVICE (KEEPS NETWORK ALIVE IN BACKGROUND)
// ============================================================================

object BridgeHolder {
    @Volatile
    private var instance: DirectBridgeController? = null

    fun get(context: Context): DirectBridgeController {
        return instance ?: synchronized(this) {
            instance ?: DirectBridgeController(context.applicationContext).also {
                instance = it
            }
        }
    }
}

class DirectBridgeService : Service() {
    companion object {
        const val ACTION_START = "com.directbridge.app.ACTION_START"
        const val ACTION_STOP = "com.directbridge.app.ACTION_STOP"
        const val CHANNEL_STATUS = "directbridge_status_channel"
        const val CHANNEL_APPROVAL = "directbridge_approval_channel"
        const val NOTIF_ID_STATUS = 1001
        const val NOTIF_ID_APPROVAL = 1002

        fun startService(context: Context) {
            val intent = Intent(context, DirectBridgeService::class.java).apply {
                action = ACTION_START
            }
            ContextCompat.startForegroundService(context, intent)
        }

        fun stopService(context: Context) {
            val intent = Intent(context, DirectBridgeService::class.java).apply {
                action = ACTION_STOP
            }
            context.startService(intent)
        }
    }

    private var wakeLock: PowerManager.WakeLock? = null
    private var wifiLock: WifiManager.WifiLock? = null
    private var serviceScope: CoroutineScope? = null

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        createNotificationChannels()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val controller = BridgeHolder.get(applicationContext)

        if (intent?.action == ACTION_STOP) {
            controller.stopBroadcastInternal()
            releaseLocks()
            serviceScope?.cancel()
            stopForeground(STOP_FOREGROUND_REMOVE)
            stopSelf()
            return START_NOT_STICKY
        }

        acquireLocks()
        promoteToForeground("Starting background Wi-Fi Direct relay...")
        controller.startBroadcastInternal()

        serviceScope?.cancel()
        serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.Main).apply {
            launch {
                controller.uiState.collect { state ->
                    if (state.isBroadcasting) {
                        val summary = "${state.ssid} • Proxy ${state.gatewayIp}:${state.proxyPort} • ${formatByteCount(state.bytesDownloaded)} ↓"
                        updateStatusNotification(summary)
                    }
                }
            }
        }

        return START_STICKY
    }

    private fun promoteToForeground(contentText: String) {
        val notification = buildStatusNotification(contentText)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE) {
            startForeground(
                NOTIF_ID_STATUS,
                notification,
                ServiceInfo.FOREGROUND_SERVICE_TYPE_CONNECTED_DEVICE
            )
        } else {
            startForeground(NOTIF_ID_STATUS, notification)
        }
    }

    private fun buildStatusNotification(contentText: String): Notification {
        val openAppIntent = PendingIntent.getActivity(
            this,
            0,
            Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )

        val stopIntent = PendingIntent.getService(
            this,
            1,
            Intent(this, DirectBridgeService::class.java).apply { action = ACTION_STOP },
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )

        return NotificationCompat.Builder(this, CHANNEL_STATUS)
            .setContentTitle("DirectBridge Active in Background")
            .setContentText(contentText)
            .setSmallIcon(android.R.drawable.stat_sys_tether_wifi)
            .setOngoing(true)
            .setContentIntent(openAppIntent)
            .addAction(android.R.drawable.ic_menu_close_clear_cancel, "Stop Broadcast", stopIntent)
            .build()
    }

    private fun updateStatusNotification(contentText: String) {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        nm.notify(NOTIF_ID_STATUS, buildStatusNotification(contentText))
    }

    @Suppress("DEPRECATION")
    private fun acquireLocks
