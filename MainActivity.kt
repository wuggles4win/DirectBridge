package com.directbridge.app

import android.Manifest
import android.annotation.SuppressLint
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.PackageManager
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.wifi.WpsInfo
import android.net.wifi.p2p.WifiP2pConfig
import android.net.wifi.p2p.WifiP2pDevice
import android.net.wifi.p2p.WifiP2pDeviceList
import android.net.wifi.p2p.WifiP2pGroup
import android.net.wifi.p2p.WifiP2pInfo
import android.net.wifi.p2p.WifiP2pManager
import android.os.Build
import android.os.Bundle
import android.os.Looper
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
    val discoveredPeers: List<PeerDeviceUi> = emptyList(),
    val connectedClients: List<ConnectedClientUi> = emptyList(),
    val ssid: String = "Not Broadcasting",
    val passphrase: String = "••••••••",
    val gatewayIp: String = "192.168.49.1",
    val proxyPort: Int = 8282,
    val upstreamStatus: String = "Checking Upstream...",
    val activeTunnels: Int = 0,
    val bytesDownloaded: Long = 0L,
    val bytesUploaded: Long = 0L,
    val statusBanner: String = "Ready to broadcast phone network via Wi-Fi Direct",
    val errorMessage: String? = null
)

class LocalNetworkProxyServer(
    private val context: Context,
    private val port: Int = 8282
) {
    private var serverSocket: ServerSocket? = null
    private var executor: ExecutorService? = null
    private val isRunning = AtomicBoolean(false)

    val activeConnections = AtomicInteger(0)
    val bytesDownloaded = AtomicLong(0L)
    val bytesUploaded = AtomicLong(0L)
    private val recentClientIps = ConcurrentHashMap<String, Long>()

    fun getActiveClientIps(): List<String> {
        val cutoff = System.currentTimeMillis() - 60_000L
        recentClientIps.entries.removeIf { it.value < cutoff }
        return recentClientIps.keys().toList()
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
                        clientSocket.soTimeout = 30_000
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

    private fun handleClient(clientSocket: Socket) {
        activeConnections.incrementAndGet()
        clientSocket.inetAddress?.hostAddress?.let { ip ->
            recentClientIps[ip] = System.currentTimeMillis()
        }
        var remoteSocket: Socket? = null
        try {
            val clientIn = BufferedInputStream(clientSocket.getInputStream())
            val clientOut = BufferedOutputStream(clientSocket.getOutputStream())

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

class DirectBridgeController(private val context: Context) {
    private val wifiP2pManager = context.getSystemService(Context.WIFI_P2P_SERVICE) as WifiP2pManager
    private val channel: WifiP2pManager.Channel = wifiP2pManager.initialize(context, Looper.getMainLooper(), null)
    private val proxyServer = LocalNetworkProxyServer(context, port = 8282)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Main)

    private val _uiState = MutableStateFlow(BroadcastUiState())
    val uiState: StateFlow<BroadcastUiState> = _uiState.asStateFlow()

    private var telemetryJob: Job? = null
    private var receiverRegistered = false
    private var lastP2pGroupClients: List<ConnectedClientUi> = emptyList()

    private val p2pReceiver = object : BroadcastReceiver() {
        override fun onReceive(ctx: Context?, intent: Intent?) {
            when (intent?.action) {
                WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION -> fetchGroupDetails()
                WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION -> requestDiscoveredPeers()
                WifiP2pManager.WIFI_P2P_DISCOVERY_CHANGED_ACTION -> {
                    val discoveryState = intent.getIntExtra(
                        WifiP2pManager.EXTRA_DISCOVERY_STATE,
                        WifiP2pManager.WIFI_P2P_DISCOVERY_STOPPED
                    )
                    val scanning = discoveryState == WifiP2pManager.WIFI_P2P_DISCOVERY_STARTED
                    _uiState.update { it.copy(isScanningPeers = scanning) }
                }
                WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION -> {
                    val state = intent.getIntExtra(WifiP2pManager.EXTRA_WIFI_STATE, -1)
                    if (state != WifiP2pManager.WIFI_P2P_STATE_ENABLED) {
                        _uiState.update {
                            it.copy(errorMessage = "Wi-Fi radio is turned off. Please enable Wi-Fi to broadcast.")
                        }
                    } else {
                        _uiState.update { it.copy(errorMessage = null) }
                    }
                }
            }
        }
    }

    init {
        registerReceiver()
        updateUpstreamNetworkStatus()
    }

    private fun registerReceiver() {
        if (!receiverRegistered) {
            val filter = IntentFilter().apply {
                addAction(WifiP2pManager.WIFI_P2P_STATE_CHANGED_ACTION)
                addAction(WifiP2pManager.WIFI_P2P_CONNECTION_CHANGED_ACTION)
                addAction(WifiP2pManager.WIFI_P2P_PEERS_CHANGED_ACTION)
                addAction(WifiP2pManager.WIFI_P2P_DISCOVERY_CHANGED_ACTION)
            }
            ContextCompat.registerReceiver(
                context,
                p2pReceiver,
                filter,
                ContextCompat.RECEIVER_NOT_EXPORTED
            )
            receiverRegistered = true
        }
    }

    fun updateUpstreamNetworkStatus() {
        val cm = context.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
        val network = cm.activeNetwork
        val caps = cm.getNetworkCapabilities(network)
        val status = when {
            caps == null -> "No Upstream Internet Detected"
            caps.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) -> "Cellular Data Active (Standard APN)"
            caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) -> "Upstream Wi-Fi Active"
            caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET) -> "Upstream Ethernet Active"
            else -> "Connected (Standard Interface)"
        }
        _uiState.update { it.copy(upstreamStatus = status) }
    }

    @SuppressLint("MissingPermission")
    fun startBroadcast() {
        updateUpstreamNetworkStatus()
        _uiState.update {
            it.copy(
                isStarting = true,
                errorMessage = null,
                statusBanner = "Initializing Wi-Fi Direct Access Point..."
            )
        }

        wifiP2pManager.removeGroup(channel, object : WifiP2pManager.ActionListener {
            override fun onSuccess() = createAutonomousGroup()
            override fun onFailure(reason: Int) = createAutonomousGroup()
        })
    }

    @SuppressLint("MissingPermission")
    private fun createAutonomousGroup() {
        wifiP2pManager.createGroup(channel, object : WifiP2pManager.ActionListener {
            override fun onSuccess() {
                proxyServer.start { proxyErr ->
                    _uiState.update { it.copy(errorMessage = proxyErr) }
                }

                _uiState.update {
                    it.copy(
                        isBroadcasting = true,
                        isStarting = false,
                        statusBanner = "Broadcasting Network • Ready for Proxy Connections"
                    )
                }

                scope.launch {
                    repeat(8) {
                        fetchGroupDetails()
                        delay(450)
                    }
                }
                startTelemetryLoop()
            }

            override fun onFailure(reason: Int) {
                val reasonText = when (reason) {
                    WifiP2pManager.P2P_UNSUPPORTED -> "Wi-Fi Direct is unsupported on this hardware."
                    WifiP2pManager.BUSY -> "Wi-Fi hardware is busy. Toggle Wi-Fi off/on and retry."
                    else -> "Failed to create Wi-Fi Direct group (Code $reason). Ensure Wi-Fi & Location/Nearby permissions are enabled."
                }
                _uiState.update {
                    it.copy(
                        isBroadcasting = false,
                        isStarting = false,
                        errorMessage = reasonText,
                        statusBanner = "Broadcast Stopped"
                    )
                }
            }
        })
    }

    @SuppressLint("MissingPermission")
    private fun fetchGroupDetails() {
        wifiP2pManager.requestGroupInfo(channel) { group: WifiP2pGroup? ->
            if (group != null) {
                lastP2pGroupClients = group.clientList.map { device ->
                    ConnectedClientUi(
                        name = device.deviceName.ifBlank { "Wi-Fi Direct Device" },
                        address = device.deviceAddress ?: "Connected Peer",
                        connectionType = "Wi-Fi Direct"
                    )
                }
                _uiState.update {
                    it.copy(
                        isBroadcasting = true,
                        isStarting = false,
                        ssid = group.networkName ?: "DIRECT-Bridge",
                        passphrase = group.passphrase ?: "Unavailable",
                        connectedClients = mergeConnectedClients()
                    )
                }
            }
        }

        wifiP2pManager.requestConnectionInfo(channel) { info: WifiP2pInfo? ->
            val ownerIp = info?.groupOwnerAddress?.hostAddress
            if (!ownerIp.isNullOrBlank()) {
                _uiState.update { it.copy(gatewayIp = ownerIp) }
            }
        }
    }

    private fun mergeConnectedClients(): List<ConnectedClientUi> {
        val combined = mutableListOf<ConnectedClientUi>()
        combined.addAll(lastP2pGroupClients)
        proxyServer.getActiveClientIps().forEach { ip ->
            combined.add(
                ConnectedClientUi(
                    name = "Proxy Client ($ip)",
                    address = ip,
                    connectionType = "HTTP/HTTPS Proxy"
                )
            )
        }
        return combined
    }

    @SuppressLint("MissingPermission")
    fun startPeerDiscovery() {
        _uiState.update { it.copy(isScanningPeers = true, errorMessage = null) }
        wifiP2pManager.discoverPeers(channel, object : WifiP2pManager.ActionListener {
            override fun onSuccess() = requestDiscoveredPeers()
            override fun onFailure(reason: Int) {
                val msg = when (reason) {
                    WifiP2pManager.BUSY -> "Wi-Fi radio is busy scanning. Try again in a moment."
                    WifiP2pManager.P2P_UNSUPPORTED -> "Wi-Fi Direct discovery is unsupported on this device."
                    else -> "Peer discovery failed (Code $reason). Ensure Wi-Fi and Location/Nearby permissions are enabled."
                }
                _uiState.update { it.copy(isScanningPeers = false, errorMessage = msg) }
            }
        })
    }

    @SuppressLint("MissingPermission")
    fun stopPeerDiscovery() {
        wifiP2pManager.stopPeerDiscovery(channel, object : WifiP2pManager.ActionListener {
            override fun onSuccess() { _uiState.update { it.copy(isScanningPeers = false) } }
            override fun onFailure(reason: Int) { _uiState.update { it.copy(isScanningPeers = false) } }
        })
    }

    @SuppressLint("MissingPermission")
    private fun requestDiscoveredPeers() {
        wifiP2pManager.requestPeers(channel) { peers: WifiP2pDeviceList? ->
            val mappedPeers = peers?.deviceList?.map { device ->
                PeerDeviceUi(
                    deviceName = device.deviceName.ifBlank { "Unnamed Device" },
                    deviceAddress = device.deviceAddress ?: "",
                    status = device.status,
                    statusLabel = mapPeerStatus(device.status)
                )
            }?.sortedBy { it.status } ?: emptyList()

            _uiState.update { it.copy(discoveredPeers = mappedPeers) }
        }
    }

    private fun mapPeerStatus(status: Int): String {
        return when (status) {
            WifiP2pDevice.CONNECTED -> "Connected"
            WifiP2pDevice.INVITED -> "Invited"
            WifiP2pDevice.FAILED -> "Failed"
            WifiP2pDevice.AVAILABLE -> "Available"
            WifiP2pDevice.UNAVAILABLE -> "Unavailable"
            else -> "Unknown"
        }
    }

    @SuppressLint("MissingPermission")
    fun connectToPeer(deviceAddress: String) {
        if (deviceAddress.isBlank()) return

        proxyServer.start { proxyErr ->
            _uiState.update { it.copy(errorMessage = proxyErr) }
        }
        startTelemetryLoop()

        val config = WifiP2pConfig().apply {
            this.deviceAddress = deviceAddress
            wps.setup = WpsInfo.PBC
            groupOwnerIntent = 15
        }

        _uiState.update {
            it.copy(
                errorMessage = null,
                statusBanner = "Sending direct connection invite..."
            )
        }

        wifiP2pManager.connect(channel, config, object : WifiP2pManager.ActionListener {
            override fun onSuccess() {
                _uiState.update {
                    it.copy(statusBanner = "Invitation sent • Accept prompt on target device")
                }
                requestDiscoveredPeers()
            }

            override fun onFailure(reason: Int) {
                _uiState.update {
                    it.copy(
                        errorMessage = "Direct connection failed (Code $reason). Try connecting via the Wi-Fi SSID & password instead."
                    )
                }
            }
        })
    }

    @SuppressLint("MissingPermission")
    fun cancelPeerConnection() {
        wifiP2pManager.cancelConnect(channel, object : WifiP2pManager.ActionListener {
            override fun onSuccess() = requestDiscoveredPeers()
            override fun onFailure(reason: Int) {}
        })
    }

    @SuppressLint("MissingPermission")
    fun stopBroadcast() {
        telemetryJob?.cancel()
        proxyServer.stop()
        stopPeerDiscovery()
        lastP2pGroupClients = emptyList()
        wifiP2pManager.removeGroup(channel, object : WifiP2pManager.ActionListener {
            override fun onSuccess() {}
            override fun onFailure(reason: Int) {}
        })

        _uiState.update {
            it.copy(
                isBroadcasting = false,
                isStarting = false,
                isScanningPeers = false,
                connectedClients = emptyList(),
                ssid = "Not Broadcasting",
                passphrase = "••••••••",
                activeTunnels = 0,
                statusBanner = "Broadcast Stopped"
            )
        }
    }

    private fun startTelemetryLoop() {
        telemetryJob?.cancel()
        telemetryJob = scope.launch {
            while (isActive) {
                updateUpstreamNetworkStatus()
                _uiState.update {
                    it.copy(
                        activeTunnels = proxyServer.activeConnections.get(),
                        bytesDownloaded = proxyServer.bytesDownloaded.get(),
                        bytesUploaded = proxyServer.bytesUploaded.get(),
                        connectedClients = mergeConnectedClients()
                    )
                }
                delay(500)
            }
        }
    }

    fun destroy() {
        stopBroadcast()
        if (receiverRegistered) {
            try {
                context.unregisterReceiver(p2pReceiver)
            } catch (_: Exception) {
            }
            receiverRegistered = false
        }
        scope.cancel()
    }
}

class MainActivity : ComponentActivity() {
    private lateinit var controller: DirectBridgeController

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        controller = DirectBridgeController(applicationContext)

        setContent {
            DirectBridgeTheme {
                DirectBridgeScreen(controller = controller)
            }
        }
    }

    override fun onDestroy() {
        super.onDestroy()
        controller.destroy()
    }
}

@Composable
fun DirectBridgeTheme(content: @Composable () -> Unit) {
    val darkTheme = isSystemInDarkTheme()
    val colorScheme = if (darkTheme) {
        darkColorScheme(
            primary = Color(0xFF10B981),
            onPrimary = Color(0xFF022C22),
            primaryContainer = Color(0xFF064E3B),
            secondary = Color(0xFF38BDF8),
            background = Color(0xFF0B1120),
            surface = Color(0xFF111827),
            surfaceVariant = Color(0xFF1E293B),
            onBackground = Color(0xFFF8FAFC),
            onSurface = Color(0xFFF1F5F9),
            onSurfaceVariant = Color(0xFF94A3B8),
            error = Color(0xFFF87171)
        )
    } else {
        lightColorScheme(
            primary = Color(0xFF059669),
            onPrimary = Color.White,
            primaryContainer = Color(0xFFD1FAE5),
            secondary = Color(0xFF0284C7),
            background = Color(0xFFF8FAFC),
            surface = Color.White,
            surfaceVariant = Color(0xFFF1F5F9),
            onBackground = Color(0xFF0F172A),
            onSurface = Color(0xFF1E293B),
            onSurfaceVariant = Color(0xFF64748B),
            error = Color(0xFFDC2626)
        )
    }

    MaterialTheme(
        colorScheme = colorScheme,
        content = content
    )
}

@Composable
fun DirectBridgeScreen(controller: DirectBridgeController) {
    val context = LocalContext.current
    val clipboardManager = LocalClipboardManager.current
    val state by controller.uiState.collectAsState()

    var showPassword by remember { mutableStateOf(true) }
    var copiedLabel by remember { mutableStateOf<String?>(null) }
    var showGuide by remember { mutableStateOf(true) }

    val requiredPermissions = remember {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            arrayOf(Manifest.permission.NEARBY_WIFI_DEVICES)
        } else {
            arrayOf(
                Manifest.permission.ACCESS_FINE_LOCATION,
                Manifest.permission.ACCESS_COARSE_LOCATION
            )
        }
    }

    var hasPermissions by remember {
        mutableStateOf(
            requiredPermissions.all {
                ContextCompat.checkSelfPermission(context, it) == PackageManager.PERMISSION_GRANTED
            }
        )
    }

    val permissionLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.RequestMultiplePermissions()
    ) { results ->
        hasPermissions = results.values.all { it }
        if (hasPermissions) {
            controller.startBroadcast()
        }
    }

    LaunchedEffect(copiedLabel) {
        if (copiedLabel != null) {
            delay(2000)
            copiedLabel = null
        }
    }

    Surface(
        modifier = Modifier.fillMaxSize(),
        color = MaterialTheme.colorScheme.background
    ) {
        Column(
            modifier = Modifier
                .fillMaxSize()
                .statusBarsPadding()
                .navigationBarsPadding()
                .verticalScroll(rememberScrollState())
                .padding(horizontal = 20.dp, vertical = 16.dp),
            horizontalAlignment = Alignment.CenterHorizontally
        ) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Column {
                    Text(
                        text = "DirectBridge",
                        style = MaterialTheme.typography.headlineMedium,
                        fontWeight = FontWeight.ExtraBold,
                        color = MaterialTheme.colorScheme.onBackground
                    )
                    Text(
                        text = "Non-Tether Wi-Fi Direct Relay",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }

                Surface(
                    shape = RoundedCornerShape(50),
                    color = MaterialTheme.colorScheme.surfaceVariant,
                    modifier = Modifier.border(
                        1.dp,
                        MaterialTheme.colorScheme.primary.copy(alpha = 0.35f),
                        RoundedCornerShape(50)
                    )
                ) {
                    Row(
                        modifier = Modifier.padding(horizontal = 12.dp, vertical = 6.dp),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Icon(
                            imageVector = Icons.Rounded.CellTower,
                            contentDescription = null,
                            tint = MaterialTheme.colorScheme.primary,
                            modifier = Modifier.size(16.dp)
                        )
                        Spacer(modifier = Modifier.width(6.dp))
                        Text(
                            text = if (state.upstreamStatus.contains("Cellular")) "Phone Data" else "Upstream OK",
                            style = MaterialTheme.typography.labelSmall,
                            fontWeight = FontWeight.SemiBold,
                            color = MaterialTheme.colorScheme.onSurface
                        )
                    }
                }
            }

            Spacer(modifier = Modifier.height(24.dp))

            if (!hasPermissions) {
                Card(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(bottom = 16.dp),
                    shape = RoundedCornerShape(16.dp),
                    colors = CardDefaults.cardColors(
                        containerColor = MaterialTheme.colorScheme.error.copy(alpha = 0.14f)
                    )
                ) {
                    Column(modifier = Modifier.padding(16.dp)) {
                        Text(
                            text = "Wi-Fi Direct Permission Required",
                            style = MaterialTheme.typography.titleSmall,
                            fontWeight = FontWeight.Bold,
                            color = MaterialTheme.colorScheme.error
                        )
                        Spacer(modifier = Modifier.height(4.dp))
                        Text(
                            text = "Android requires Nearby Wi-Fi Devices (or Location on older OS versions) to create an autonomous Wi-Fi Direct group.",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurface
                        )
                        Spacer(modifier = Modifier.height(12.dp))
                        Button(
                            onClick = { permissionLauncher.launch(requiredPermissions) },
                            colors = ButtonDefaults.buttonColors(
                                containerColor = MaterialTheme.colorScheme.primary
                            )
                        ) {
                            Text("Grant Permission")
                        }
                    }
                }
            }

            state.errorMessage?.let { err ->
                Card(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(bottom = 16.dp),
                    shape = RoundedCornerShape(16.dp),
                    colors = CardDefaults.cardColors(
                        containerColor = MaterialTheme.colorScheme.error.copy(alpha = 0.15f)
                    )
                ) {
                    Row(
                        modifier = Modifier.padding(14.dp),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Icon(
                            imageVector = Icons.Rounded.Warning,
                            contentDescription = null,
                            tint = MaterialTheme.colorScheme.error
                        )
                        Spacer(modifier = Modifier.width(10.dp))
                        Text(
                            text = err,
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.error
                        )
                    }
                }
            }

            BroadcastPowerHub(
                isBroadcasting = state.isBroadcasting,
                isStarting = state.isStarting,
                statusText = state.statusBanner,
                upstreamText = state.upstreamStatus,
                onToggle = {
                    if (!hasPermissions) {
                        permissionLauncher.launch(requiredPermissions)
                    } else if (state.isBroadcasting) {
                        controller.stopBroadcast()
                    } else {
                        controller.startBroadcast()
                    }
                }
            )

            Spacer(modifier = Modifier.height(24.dp))

            Card(
                modifier = Modifier.fillMaxWidth(),
                shape = RoundedCornerShape(20.dp),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
                elevation = CardDefaults.cardElevation(defaultElevation = 2.dp)
            ) {
                Column(modifier = Modifier.padding(18.dp)) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Text(
                            text = "BROADCAST CREDENTIALS",
                            style = MaterialTheme.typography.labelMedium,
                            fontWeight = FontWeight.Bold,
                            letterSpacing = 1.sp,
                            color = MaterialTheme.colorScheme.primary
                        )
                        if (copiedLabel != null) {
                            Text(
                                text = "Copied $copiedLabel!",
                                style = MaterialTheme.typography.labelSmall,
                                fontWeight = FontWeight.Bold,
                                color = MaterialTheme.colorScheme.primary
                            )
                        }
                    }

                    Spacer(modifier = Modifier.height(14.dp))

                    CredentialRow(
                        icon = Icons.Rounded.Wifi,
                        label = "Wi-Fi Network (SSID)",
                        value = state.ssid,
                        isMonospace = true,
                        onCopy = {
                            if (state.isBroadcasting) {
                                clipboardManager.setText(AnnotatedString(state.ssid))
                                copiedLabel = "SSID"
                            }
                        }
                    )

                    HorizontalDivider(
                        modifier = Modifier.padding(vertical = 12.dp),
                        color = MaterialTheme.colorScheme.surfaceVariant
                    )

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            modifier = Modifier.weight(1f)
                        ) {
                            Icon(
                                imageVector = Icons.Rounded.Lock,
                                contentDescription = null,
                                tint = MaterialTheme.colorScheme.onSurfaceVariant,
                                modifier = Modifier.size(20.dp)
                            )
                            Spacer(modifier = Modifier.width(12.dp))
                            Column {
                                Text(
                                    text = "WPA2 Password",
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant
                                )
                                Text(
                                    text = if (showPassword || !state.isBroadcasting) state.passphrase else "••••••••••••",
                                    style = MaterialTheme.typography.bodyLarge,
                                    fontWeight = FontWeight.Bold,
                                    fontFamily = FontFamily.Monospace,
                                    color = MaterialTheme.colorScheme.onSurface
                                )
                            }
                        }

                        Row {
                            IconButton(onClick = { showPassword = !showPassword }) {
                                Icon(
                                    imageVector = if (showPassword) Icons.Rounded.VisibilityOff else Icons.Rounded.Visibility,
                                    contentDescription = "Toggle Password Visibility",
                                    tint = MaterialTheme.colorScheme.onSurfaceVariant
                                )
                            }
                            IconButton(
                                onClick = {
                                    if (state.isBroadcasting) {
                                        clipboardManager.setText(AnnotatedString(state.passphrase))
                                        copiedLabel = "Password"
                                    }
                                }
                            ) {
                                Icon(
                                    imageVector = Icons.Rounded.ContentCopy,
                                    contentDescription = "Copy Password",
                                    tint = MaterialTheme.colorScheme.primary
                                )
                            }
                        }
                    }

                    HorizontalDivider(
                        modifier = Modifier.padding(vertical = 12.dp),
                        color = MaterialTheme.colorScheme.surfaceVariant
                    )

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(12.dp)
                    ) {
                        Surface(
                            modifier = Modifier
                                .weight(1.4f)
                                .clip(RoundedCornerShape(12.dp))
                                .clickable {
                                    clipboardManager.setText(AnnotatedString(state.gatewayIp))
                                    copiedLabel = "Proxy IP"
                                },
                            color = MaterialTheme.colorScheme.surfaceVariant
                        ) {
                            Column(modifier = Modifier.padding(12.dp)) {
                                Text(
                                    text = "HTTP Proxy Host",
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant
                                )
                                Spacer(modifier = Modifier.height(2.dp))
                                Row(
                                    verticalAlignment = Alignment.CenterVertically,
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                    modifier = Modifier.fillMaxWidth()
                                ) {
                                    Text(
                                        text = state.gatewayIp,
                                        style = MaterialTheme.typography.bodyMedium,
                                        fontWeight = FontWeight.Bold,
                                        fontFamily = FontFamily.Monospace
                                    )
                                    Icon(
                                        imageVector = Icons.Rounded.ContentCopy,
                                        contentDescription = null,
                                        modifier = Modifier.size(14.dp),
                                        tint = MaterialTheme.colorScheme.primary
                                    )
                                }
                            }
                        }

                        Surface(
                            modifier = Modifier
                                .weight(1f)
                                .clip(RoundedCornerShape(12.dp))
                                .clickable {
                                    clipboardManager.setText(AnnotatedString(state.proxyPort.toString()))
                                    copiedLabel = "Port"
                                },
                            color = MaterialTheme.colorScheme.surfaceVariant
                        ) {
                            Column(modifier = Modifier.padding(12.dp)) {
                                Text(
                                    text = "Proxy Port",
                                    style = MaterialTheme.typography.labelSmall,
                                    color = MaterialTheme.colorScheme.onSurfaceVariant
                                )
                                Spacer(modifier = Modifier.height(2.dp))
                                Row(
                                    verticalAlignment = Alignment.CenterVertically,
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                    modifier = Modifier.fillMaxWidth()
                                ) {
                                    Text(
                                        text = state.proxyPort.toString(),
                                        style = MaterialTheme.typography.bodyMedium,
                                        fontWeight = FontWeight.Bold,
                                        fontFamily = FontFamily.Monospace
                                    )
                                    Icon(
                                        imageVector = Icons.Rounded.ContentCopy,
                                        contentDescription = null,
                                        modifier = Modifier.size(14.dp),
                                        tint = MaterialTheme.colorScheme.primary
                                    )
                                }
                            }
                        }
                    }
                }
            }

            Spacer(modifier = Modifier.height(16.dp))

            DeviceDiscoveryCard(
                isScanning = state.isScanningPeers,
                discoveredPeers = state.discoveredPeers,
                connectedClients = state.connectedClients,
                onToggleScan = {
                    if (!hasPermissions) {
                        permissionLauncher.launch(requiredPermissions)
                    } else if (state.isScanningPeers) {
                        controller.stopPeerDiscovery()
                    } else {
                        controller.startPeerDiscovery()
                    }
                },
                onConnectPeer = { address ->
                    if (!hasPermissions) {
                        permissionLauncher.launch(requiredPermissions)
                    } else {
                        controller.connectToPeer(address)
                    }
                },
                onCancelInvite = {
                    controller.cancelPeerConnection()
                }
            )

            Spacer(modifier = Modifier.height(16.dp))

            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(12.dp)
            ) {
                TelemetryCard(
                    modifier = Modifier.weight(1f),
                    title = "Active Tunnels",
                    value = state.activeTunnels.toString(),
                    icon = Icons.Rounded.SwapVert,
                    accent = MaterialTheme.colorScheme.secondary
                )
                TelemetryCard(
                    modifier = Modifier.weight(1f),
                    title = "Downloaded",
                    value = formatByteCount(state.bytesDownloaded),
                    icon = Icons.Rounded.ArrowDownward,
                    accent = MaterialTheme.colorScheme.primary
                )
                TelemetryCard(
                    modifier = Modifier.weight(1f),
                    title = "Uploaded",
                    value = formatByteCount(state.bytesUploaded),
                    icon = Icons.Rounded.ArrowUpward,
                    accent = Color(0xFFF59E0B)
                )
            }

            Spacer(modifier = Modifier.height(16.dp))

            Card(
                modifier = Modifier.fillMaxWidth(),
                shape = RoundedCornerShape(20.dp),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface)
            ) {
                Column(modifier = Modifier.padding(18.dp)) {
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clickable { showGuide = !showGuide },
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Row(verticalAlignment = Alignment.CenterVertically) {
                            Icon(
                                imageVector = Icons.Rounded.Info,
                                contentDescription = null,
                                tint = MaterialTheme.colorScheme.secondary
                            )
                            Spacer(modifier = Modifier.width(8.dp))
                            Text(
                                text = "Client Setup Instructions",
                                style = MaterialTheme.typography.titleSmall,
                                fontWeight = FontWeight.Bold
                            )
                        }
                        Icon(
                            imageVector = if (showGuide) Icons.Rounded.ExpandLess else Icons.Rounded.ExpandMore,
                            contentDescription = null
                        )
                    }

                    AnimatedVisibility(visible = showGuide) {
                        Column(modifier = Modifier.padding(top = 12.dp)) {
                            GuideStep(
                                number = "1",
                                text = "On your laptop, tablet, or secondary phone, open Wi-Fi settings and connect to the SSID shown above using the WPA2 password."
                            )
                            Spacer(modifier = Modifier.height(8.dp))
                            GuideStep(
                                number = "2",
                                text = "In that device's Wi-Fi network details, set HTTP Proxy to Manual."
                            )
                            Spacer(modifier = Modifier.height(8.dp))
                            GuideStep(
                                number = "3",
                                text = "Enter Server/Host: ${state.gatewayIp} and Port: ${state.proxyPort}. All web and app traffic will now route over your phone's primary data connection."
                            )
                        }
                    }
                }
            }

            Spacer(modifier = Modifier.height(24.dp))
        }
    }
}

@Composable
fun DeviceDiscoveryCard(
    isScanning: Boolean,
    discoveredPeers: List<PeerDeviceUi>,
    connectedClients: List<ConnectedClientUi>,
    onToggleScan: () -> Unit,
    onConnectPeer: (String) -> Unit,
    onCancelInvite: () -> Unit
) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(20.dp),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface),
        elevation = CardDefaults.cardElevation(defaultElevation = 2.dp)
    ) {
        Column(modifier = Modifier.padding(18.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Row(verticalAlignment = Alignment.CenterVertically) {
                    Icon(
                        imageVector = Icons.Rounded.Devices,
                        contentDescription = null,
                        tint = MaterialTheme.colorScheme.secondary,
                        modifier = Modifier.size(20.dp)
                    )
                    Spacer(modifier = Modifier.width(8.dp))
                    Column {
                        Text(
                            text = "DEVICE DISCOVERY",
                            style = MaterialTheme.typography.labelMedium,
                            fontWeight = FontWeight.Bold,
                            letterSpacing = 1.sp,
                            color = MaterialTheme.colorScheme.secondary
                        )
                        Text(
                            text = if (isScanning) "Scanning nearby Wi-Fi Direct radios..." else "Scan & direct-pair nearby devices",
                            style = MaterialTheme.typography.labelSmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant
                        )
                    }
                }

                FilledTonalButton(
                    onClick = onToggleScan,
                    contentPadding = PaddingValues(horizontal = 14.dp, vertical = 6.dp),
                    shape = RoundedCornerShape(50)
                ) {
                    Icon(
                        imageVector = if (isScanning) Icons.Rounded.Stop else Icons.Rounded.Radar,
                        contentDescription = null,
                        modifier = Modifier.size(16.dp)
                    )
                    Spacer(modifier = Modifier.width(6.dp))
                    Text(
                        text = if (isScanning) "Stop" else "Scan",
                        style = MaterialTheme.typography.labelMedium,
                        fontWeight = FontWeight.Bold
                    )
                }
            }

            if (connectedClients.isNotEmpty()) {
                Spacer(modifier = Modifier.height(14.dp))
                Text(
                    text = "CONNECTED DEVICES (${connectedClients.size})",
                    style = MaterialTheme.typography.labelSmall,
                    fontWeight = FontWeight.Bold,
                    color = MaterialTheme.colorScheme.primary
                )
                Spacer(modifier = Modifier.height(8.dp))
                connectedClients.forEach { client ->
                    Surface(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(bottom = 8.dp),
                        shape = RoundedCornerShape(12.dp),
                        color = MaterialTheme.colorScheme.primary.copy(alpha = 0.10f)
                    ) {
                        Row(
                            modifier = Modifier.padding(horizontal = 12.dp, vertical = 10.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.SpaceBetween
                        ) {
                            Row(
                                verticalAlignment = Alignment.CenterVertically,
                                modifier = Modifier.weight(1f)
                            ) {
                                Icon(
                                    imageVector = Icons.Rounded.CheckCircle,
                                    contentDescription = null,
                                    tint = MaterialTheme.colorScheme.primary,
                                    modifier = Modifier.size(18.dp)
                                )
                                Spacer(modifier = Modifier.width(10.dp))
                                Column {
                                    Text(
                                        text = client.name,
                                        style = MaterialTheme.typography.bodyMedium,
                                        fontWeight = FontWeight.SemiBold,
                                        color = MaterialTheme.colorScheme.onSurface
                                    )
                                    Text(
                                        text = "${client.connectionType} • ${client.address}",
                                        style = MaterialTheme.typography.labelSmall,
                                        fontFamily = FontFamily.Monospace,
                                        color = MaterialTheme.colorScheme.onSurfaceVariant
                                    )
                                }
                            }
                        }
                    }
                }
            }

            Spacer(modifier = Modifier.height(12.dp))

            if (discoveredPeers.isEmpty()) {
                Surface(
                    modifier = Modifier.fillMaxWidth(),
                    shape = RoundedCornerShape(12.dp),
                    color = MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.6f)
                ) {
                    Text(
                        text = if (isScanning) {
                            "Searching for nearby Android, Windows, or Wi-Fi Direct devices..."
                        } else {
                            "No nearby Wi-Fi Direct peers listed yet. Tap Scan to discover nearby devices, or connect any device using the SSID & password above."
                        },
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                        modifier = Modifier.padding(14.dp)
                    )
                }
            } else {
                discoveredPeers.forEachIndexed { index, peer ->
                    if (index > 0) {
                        HorizontalDivider(
                            modifier = Modifier.padding(vertical = 8.dp),
                            color = MaterialTheme.colorScheme.surfaceVariant
                        )
                    }
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            modifier = Modifier.weight(1f)
                        ) {
                            Icon(
                                imageVector = Icons.Rounded.Smartphone,
                                contentDescription = null,
                                tint = MaterialTheme.colorScheme.onSurfaceVariant,
                                modifier = Modifier.size(20.dp)
                            )
                            Spacer(modifier = Modifier.width(10.dp))
                            Column {
                                Text(
                                    text = peer.deviceName,
                                    style = MaterialTheme.typography.bodyMedium,
                                    fontWeight = FontWeight.SemiBold,
                                    color = MaterialTheme.colorScheme.onSurface
                                )
                                Text(
                                    text = "${peer.statusLabel} • ${peer.deviceAddress}",
                                    style = MaterialTheme.typography.labelSmall,
                                    fontFamily = FontFamily.Monospace,
                                    color = if (peer.status == WifiP2pDevice.CONNECTED) {
                                        MaterialTheme.colorScheme.primary
                                    } else {
                                        MaterialTheme.colorScheme.onSurfaceVariant
                                    }
                                )
                            }
                        }

                        when (peer.status) {
                            WifiP2pDevice.AVAILABLE, WifiP2pDevice.FAILED -> {
                                Button(
                                    onClick = { onConnectPeer(peer.deviceAddress) },
                                    contentPadding = PaddingValues(horizontal = 12.dp, vertical = 4.dp),
                                    shape = RoundedCornerShape(10.dp)
                                ) {
                                    Text(
                                        text = "Connect",
                                        style = MaterialTheme.typography.labelSmall,
                                        fontWeight = FontWeight.Bold
                                    )
                                }
                            }
                            WifiP2pDevice.INVITED -> {
                                OutlinedButton(
                                    onClick = onCancelInvite,
                                    contentPadding = PaddingValues(horizontal = 12.dp, vertical = 4.dp),
                                    shape = RoundedCornerShape(10.dp)
                                ) {
                                    Text(
                                        text = "Cancel",
                                        style = MaterialTheme.typography.labelSmall
                                    )
                                }
                            }
                            WifiP2pDevice.CONNECTED -> {
                                Surface(
                                    shape = RoundedCornerShape(8.dp),
                                    color = MaterialTheme.colorScheme.primary.copy(alpha = 0.16f)
                                ) {
                                    Text(
                                        text = "Paired",
                                        style = MaterialTheme.typography.labelSmall,
                                        fontWeight = FontWeight.Bold,
                                        color = MaterialTheme.colorScheme.primary,
                                        modifier = Modifier.padding(horizontal = 10.dp, vertical = 6.dp)
                                    )
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

@Composable
fun BroadcastPowerHub(
    isBroadcasting: Boolean,
    isStarting: Boolean,
    statusText: String,
    upstreamText: String,
    onToggle: () -> Unit
) {
    val infiniteTransition = rememberInfiniteTransition(label = "radar")
    val pulseScale by infiniteTransition.animateFloat(
        initialValue = 1f,
        targetValue = 1.32f,
        animationSpec = infiniteRepeatable(
            animation = tween(1600, easing = FastOutSlowInEasing),
            repeatMode = RepeatMode.Restart
        ),
        label = "pulseScale"
    )
    val pulseAlpha by infiniteTransition.animateFloat(
        initialValue = 0.45f,
        targetValue = 0f,
        animationSpec = infiniteRepeatable(
            animation = tween(1600, easing = FastOutSlowInEasing),
            repeatMode = RepeatMode.Restart
        ),
        label = "pulseAlpha"
    )

    Column(
        horizontalAlignment = Alignment.CenterHorizontally,
        modifier = Modifier.fillMaxWidth()
    ) {
        Box(
            contentAlignment = Alignment.Center,
            modifier = Modifier.size(164.dp)
        ) {
            if (isBroadcasting) {
                Box(
                    modifier = Modifier
                        .size(130.dp)
                        .scale(pulseScale)
                        .clip(CircleShape)
                        .background(MaterialTheme.colorScheme.primary.copy(alpha = pulseAlpha))
                )
            }

            Box(
                contentAlignment = Alignment.Center,
                modifier = Modifier
                    .size(130.dp)
                    .clip(CircleShape)
                    .background(
                        brush = if (isBroadcasting) {
                            Brush.linearGradient(
                                listOf(
                                    MaterialTheme.colorScheme.primary,
                                    Color(0xFF059669)
                                )
                            )
                        } else {
                            Brush.linearGradient(
                                listOf(
                                    MaterialTheme.colorScheme.surfaceVariant,
                                    MaterialTheme.colorScheme.surface
                                )
                            )
                        }
                    )
                    .border(
                        width = 3.dp,
                        color = if (isBroadcasting) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.onSurfaceVariant.copy(alpha = 0.3f),
                        shape = CircleShape
                    )
                    .clickable(enabled = !isStarting) { onToggle() }
            ) {
                Column(horizontalAlignment = Alignment.CenterHorizontally) {
                    Icon(
                        imageVector = Icons.Rounded.Podcasts,
                        contentDescription = "Toggle Broadcast",
                        modifier = Modifier.size(44.dp),
                        tint = if (isBroadcasting) Color.White else MaterialTheme.colorScheme.onSurface
                    )
                    Spacer(modifier = Modifier.height(4.dp))
                    Text(
                        text = when {
                            isStarting -> "STARTING"
                            isBroadcasting -> "LIVE"
                            else -> "START"
                        },
                        style = MaterialTheme.typography.labelMedium,
                        fontWeight = FontWeight.ExtraBold,
                        letterSpacing = 1.2.sp,
                        color = if (isBroadcasting) Color.White else MaterialTheme.colorScheme.onSurface
                    )
                }
            }
        }

        Spacer(modifier = Modifier.height(12.dp))

        Text(
            text = statusText,
            style = MaterialTheme.typography.titleSmall,
            fontWeight = FontWeight.SemiBold,
            textAlign = TextAlign.Center,
            color = if (isBroadcasting) MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.onBackground
        )
        Spacer(modifier = Modifier.height(2.dp))
        Text(
            text = "Upstream: $upstreamText",
            style = MaterialTheme.typography.bodySmall,
            color = MaterialTheme.colorScheme.onSurfaceVariant
        )
    }
}

@Composable
fun CredentialRow(
    icon: ImageVector,
    label: String,
    value: String,
    isMonospace: Boolean = false,
    onCopy: () -> Unit
) {
    Row(
        modifier = Modifier.fillMaxWidth(),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.SpaceBetween
    ) {
        Row(
            verticalAlignment = Alignment.CenterVertically,
            modifier = Modifier.weight(1f)
        ) {
            Icon(
                imageVector = icon,
                contentDescription = null,
                tint = MaterialTheme.colorScheme.onSurfaceVariant,
                modifier = Modifier.size(20.dp)
            )
            Spacer(modifier = Modifier.width(12.dp))
            Column {
                Text(
                    text = label,
                    style = MaterialTheme.typography.labelSmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant
                )
                Text(
                    text = value,
                    style = MaterialTheme.typography.bodyLarge,
                    fontWeight = FontWeight.Bold,
                    fontFamily = if (isMonospace) FontFamily.Monospace else FontFamily.Default,
                    color = MaterialTheme.colorScheme.onSurface
                )
            }
        }
        IconButton(onClick = onCopy) {
            Icon(
                imageVector = Icons.Rounded.ContentCopy,
                contentDescription = "Copy $label",
                tint = MaterialTheme.colorScheme.primary
            )
        }
    }
}

@Composable
fun TelemetryCard(
    modifier: Modifier = Modifier,
    title: String,
    value: String,
    icon: ImageVector,
    accent: Color
) {
    Card(
        modifier = modifier,
        shape = RoundedCornerShape(16.dp),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surface)
    ) {
        Column(
            modifier = Modifier.padding(12.dp),
            horizontalAlignment = Alignment.Start
        ) {
            Icon(
                imageVector = icon,
                contentDescription = null,
                tint = accent,
                modifier = Modifier.size(18.dp)
            )
            Spacer(modifier = Modifier.height(8.dp))
            Text(
                text = value,
                style = MaterialTheme.typography.titleMedium,
                fontWeight = FontWeight.ExtraBold,
                fontFamily = FontFamily.Monospace
            )
            Text(
                text = title,
                style = MaterialTheme.typography.labelSmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )
        }
    }
}

@Composable
fun GuideStep(number: String, text: String) {
    Row(verticalAlignment = Alignment.Top) {
        Surface(
            shape = CircleShape,
            color = MaterialTheme.colorScheme.primary.copy(alpha = 0.18f),
            modifier = Modifier.size(22.dp)
        ) {
            Box(contentAlignment = Alignment.Center) {
                Text(
                    text = number,
                    style = MaterialTheme.typography.labelSmall,
                    fontWeight = FontWeight.Bold,
                    color = MaterialTheme.colorScheme.primary
                )
            }
        }
        Spacer(modifier = Modifier.width(10.dp))
        Text(
            text = text,
            style = MaterialTheme.typography.bodySmall,
            color = MaterialTheme.colorScheme.onSurfaceVariant,
            modifier = Modifier.weight(1f)
        )
    }
}

fun formatByteCount(bytes: Long): String {
    if (bytes < 1024) return "$bytes B"
    val kb = bytes / 1024.0
    if (kb < 1024) return String.format(Locale.US, "%.1f KB", kb)
    val mb = kb / 1024.0
    if (mb < 1024) return String.format(Locale.US, "%.1f MB", mb)
    val gb = mb / 1024.0
    return String.format(Locale.US, "%.2f GB", gb)
}