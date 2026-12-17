package me.rerere.rikkahub.data.sync.p2p

import android.content.Context
import android.content.pm.PackageManager
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.os.Build
import android.util.Log
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.ProcessLifecycleOwner
import androidx.core.content.ContextCompat
import io.ktor.serialization.kotlinx.json.json
import io.ktor.server.application.install
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.routing.routing
import io.ktor.server.sse.SSE
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import me.rerere.rikkahub.data.datastore.SettingsStore
import me.rerere.rikkahub.utils.JsonInstant
import me.rerere.rikkahub.web.routes.syncPairingRoutes
import me.rerere.rikkahub.web.routes.syncRoutes
import me.rerere.rikkahub.web.routes.syncV2Routes

private const val TAG = "SyncController"

/**
 * 双设备同步服务的生命周期控制器。
 *
 * 修复要点（用户反馈）：
 * - 设置页开关打开后必须**立即在当前进程启动服务**，不能只等 App 冷启动；
 * - 关闭开关后**立即停止**服务并清零端口/发现状态；
 * - 同步是独立 Ktor 服务，不依赖通知权限，去掉 POST_NOTIFICATIONS 门槛；
 * - start/stop 用 Mutex 串行化且幂等，避免重复注册 mDNS 或多开 HTTP 端口。
 */
class SyncController(
    private val context: Context,
    private val scope: CoroutineScope,
    private val settingsStore: SettingsStore,
    private val syncServer: SyncServer,
    private val discovery: SyncDiscovery,
    private val client: SyncClient,
    private val pairingStore: SyncPairingStore,
    private val repository: SyncRepository,
    private val mergeService: SyncMergeService,
    private val auxService: SyncAuxService,
    private val status: SyncStatus,
    private val failover: FailoverController,
    private val eventConsumer: SyncEventConsumer,
) {
    private val lifecycleMutex = Mutex()
    @Volatile
    private var running = false
    private var failoverCollectJob: Job? = null
    private var foregroundObserver: LifecycleEventObserver? = null
    private var networkCallback: ConnectivityManager.NetworkCallback? = null

    val isRunning: Boolean get() = running

    /** App 启动时调用：设置里已开启才启动 */
    fun startIfEnabled() {
        scope.launch {
            // 等设置加载完成，避免读到初始化占位值把已开启状态误判为关闭
            settingsStore.awaitLoaded()
            if (settingsStore.settingsFlow.value.syncEnabled) {
                start()
            } else {
                status.update { it.copy(enabled = false, selfPort = 0, discoveryStarted = false, paired = null) }
            }
        }
    }

    /** 幂等启动：server -> routes -> mDNS -> client -> failover */
    suspend fun start() = lifecycleMutex.withLock {
        if (running) {
            Log.i(TAG, "start: already running")
            return@withLock
        }
        // 本地网络权限（Android 37+）：mDNS 多播必需；缺权限则明确报错而不是静默跳过
        if (Build.VERSION.SDK_INT >= 37 &&
            ContextCompat.checkSelfPermission(context, "android.permission.ACCESS_LOCAL_NETWORK") != PackageManager.PERMISSION_GRANTED
        ) {
            Log.w(TAG, "start: ACCESS_LOCAL_NETWORK not granted")
            status.update { it.copy(enabled = false, stats = it.stats.copy(lastError = "缺少本地网络权限，无法发现对端")) }
            return@withLock
        }

        val settings = settingsStore.settingsFlow.value
        val deviceName = settings.syncConfig.deviceName.ifBlank { android.os.Build.MODEL }

        // 1) 独立 HTTP 服务：随机端口 + 配对鉴权
        val actualPort = syncServer.start {
            install(ContentNegotiation) { json(JsonInstant) }
            install(SSE)
            routing {
                syncPairingRoutes(pairingStore, { deviceName })
                syncRoutes(
                    repository = repository,
                    pairing = pairingStore,
                    onUrgentUserMessage = { convId, msgId, nodeId, createdAt, text, assistantId ->
                        eventConsumer.applyUrgentUserMessage(convId, msgId, nodeId, createdAt, text, assistantId)
                    },
                )
                syncV2Routes(mergeService, auxService, { status }, pairingStore, onKick = { client.reconcileNow(force = true) })
            }
        }
        val pairedNow = pairingStore.paired()
        status.update {
            it.copy(
                enabled = true,
                discoveryStarted = false,
                selfName = deviceName,
                selfId = pairingStore.selfId,
                selfPort = actualPort,
                paired = pairedNow != null,
                pairedPeerId = pairedNow?.peerId.orEmpty(),
                pairedPeerName = pairedNow?.peerName.orEmpty(),
                stats = it.stats.copy(lastError = ""),
            )
        }

        // 2) mDNS 发现：广播真实端口与稳定 deviceId
        discovery.onPeerChanged = { p ->
            // 三路发现（mDNS/UDP/NSD）任一拿到对端即记入缓存，作为组播失效时的直连兜底
            pairingStore.rememberPeerEndpoint(p.deviceId, p.address, p.port)
            // 同一设备杀进程重启会换随机端口：deviceId 不变但 address/port 变了。
            // 这种情况必须当作"重新连接"处理，否则 SSE/对账会一直打旧地址超时，
            // 只能等心跳/定时对账慢补。updatePeer 已做幂等，只有真变化才走到这里。
            val prev = status.state.value.peers.firstOrNull { it.deviceId == p.deviceId }
            val isNewPeer = prev == null
            val endpointChanged = prev != null && (prev.address != p.address || prev.port != p.port)
            status.update { s ->
                // 按稳定 deviceId 去重：同名设备/服务名变化都不会互相覆盖
                val peers = (s.peers.filter { it.deviceId != p.deviceId } + SyncStatus.Peer(
                    p.name, p.deviceId, p.address, p.port, p.lastSeen
                )).distinctBy { it.deviceId }
                // mDNS 只维护 peers 列表；peerAlive 由 FailoverController 的去抖心跳唯一裁决，
                // 避免“发现瞬间=true、下一次心跳失败=false”的高频抖动。
                s.copy(peers = peers)
            }
            // 对端首次上线、或同设备换端口重启：都立即重连 + 对账，不等定时。
            val pairedId = pairingStore.paired()?.peerId
            if (pairedId == p.deviceId && (isNewPeer || endpointChanged)) {
                if (endpointChanged) {
                    Log.i(TAG, "peer endpoint changed -> reconnect: ${p.name}@${p.address}:${p.port}")
                    // 强制 SSE 用新地址重连：current endpoint 已失效，旧长连接必须丢弃。
                    client.reconnectSse()
                }
                client.scheduleReconcile(delayMs = 500L, force = true)
            }
        }
        discovery.onPeerRemoved = { deviceId ->
            // 只从发现池移除；心跳连续的失败计数会在去抖后把 peerAlive 置 false。
            // 这里不能立即写 false，否则 mDNS 缓存刷新一次就会让设置页心跳闪一下。
            status.update { s -> s.copy(peers = s.peers.filter { it.deviceId != deviceId }) }
        }
        val started = discovery.start(port = actualPort, deviceName = deviceName, deviceId = pairingStore.selfId)
        if (!started) {
            status.update { it.copy(discoveryStarted = false, stats = it.stats.copy(lastError = "mDNS 启动失败，请检查是否连接 WiFi")) }
        }

        // 3) 事件消费端挂接（收到对端事件 -> 应用到会话 -> UI 实时刷新）
        eventConsumer.attach(repository)
        // 4) 对账客户端 + 故障接管
        client.start()
        failover.start()
        failoverCollectJob?.cancel()
        failoverCollectJob = scope.launch {
            failover.state.collect { fs ->
                status.update { s ->
                    s.copy(peerAlive = fs.peerAlive, epoch = fs.epoch, isActive = fs.isActive, heartbeatStatus = fs.status)
                }
            }
        }

        // 5) 前台恢复触发：应用从后台回到前台时立即轻量对账（网络可能已切换）
        foregroundObserver?.let { runCatching { ProcessLifecycleOwner.get().lifecycle.removeObserver(it) } }
        val observer = LifecycleEventObserver { _, event ->
            if (event == Lifecycle.Event.ON_START && running) {
                client.scheduleReconcile(delayMs = 400L)
            }
        }
        foregroundObserver = observer
        runCatching { ProcessLifecycleOwner.get().lifecycle.addObserver(observer) }

        // 6) 网络恢复触发：WiFi 重新可用/能力变化时只做轻量对账，由 SyncClient 防抖
        val connectivity = context.getSystemService(ConnectivityManager::class.java)
        networkCallback?.let { old -> runCatching { connectivity.unregisterNetworkCallback(old) } }
        val netCallback = object : ConnectivityManager.NetworkCallback() {
            override fun onAvailable(network: Network) {
                client.scheduleReconcile(delayMs = 300L)
            }

            override fun onCapabilitiesChanged(network: Network, capabilities: NetworkCapabilities) {
                if (capabilities.hasTransport(NetworkCapabilities.TRANSPORT_WIFI)) {
                    client.scheduleReconcile(delayMs = 600L)
                }
            }
        }
        networkCallback = netCallback
        runCatching {
            connectivity.registerNetworkCallback(
                NetworkRequest.Builder().addTransportType(NetworkCapabilities.TRANSPORT_WIFI).build(),
                netCallback,
            )
        }.onFailure { Log.w(TAG, "register network callback failed", it) }

        running = true
        Log.i(TAG, "started: port=$actualPort discovery=$started name=$deviceName")
    }

    /** 幂等停止：关闭所有组件并清零状态 */
    suspend fun stop() = lifecycleMutex.withLock {
        if (!running) {
            Log.i(TAG, "stop: not running, cleanup anyway")
        }
        forceCleanup()
        running = false
        Log.i(TAG, "stopped")
    }

    private suspend fun forceCleanup() {
        foregroundObserver?.let { obs -> runCatching { ProcessLifecycleOwner.get().lifecycle.removeObserver(obs) } }
        foregroundObserver = null
        networkCallback?.let { cb ->
            runCatching { context.getSystemService(ConnectivityManager::class.java).unregisterNetworkCallback(cb) }
        }
        networkCallback = null
        failoverCollectJob?.cancel()
        failoverCollectJob = null
        runCatching { failover.stop() }
        runCatching { client.stop() }
        runCatching { discovery.stop() }
        runCatching { syncServer.stop() }
        status.update {
            it.copy(
                enabled = false,
                discoveryStarted = false,
                selfPort = 0,
                peers = emptyList(),
                peerAlive = false,
                syncing = false,
                paired = pairingStore.paired() != null,
            )
        }
    }
}
