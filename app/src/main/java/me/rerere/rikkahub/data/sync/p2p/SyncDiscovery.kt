package me.rerere.rikkahub.data.sync.p2p

import android.content.Context
import android.net.wifi.WifiManager
import android.util.Log
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.net.InetAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import javax.jmdns.JmDNS
import javax.jmdns.ServiceEvent
import javax.jmdns.ServiceListener

private const val TAG = "SyncDiscovery"
/** 强制重解析周期：对端重启换随机端口后，靠它刷新 mDNS 缓存里的陈旧地址 */
private const val REFRESH_INTERVAL_MS = 6_000L
/**
 * 主动枚举网络服务周期：mDNS 不保证晚加入设备的 announcement 能送达已经启动的监听端
 * （Android 省电/组播锁释放/JmDNS 缓存都会丢），必须周期性主动 query，
 * 否则 A 先开、B 十几分钟后才开时就永远发现不了，只能靠双方重启重新 addServiceListener。
 */
private const val ENUMERATE_INTERVAL_MS = 5_000L
/** 连续重解析失败达到此次数即剔除陈旧 peer（约 36s），避免一直打旧端口超时 */
private const val PEER_MAX_MISSES = 6

/**
 * 是否接受一条 mDNS 发现结果。
 * - 空 deviceId：serviceAdded 阶段的 ServiceInfo 还没有 TXT 记录，此时的 id 为空，
 *   不能入池（否则与配对 id 永不匹配，表现为"发现了设备但对端不可达"）；必须等 serviceResolved。
 * - 自身设备：JmDNS 会把本机注册的服务也回报（组播回路/缓存），必须按稳定 deviceId 排除，
 *   否则自己被当成 peer，trustedPeer 又匹配不到配对 id，状态在 alive/unreachable 之间抖动。
 * - 无地址：没有 inetAddress 无法连接，同样不入池。
 */
internal fun shouldAcceptDiscoveredPeer(
    deviceId: String,
    hasAddress: Boolean,
    selfId: String,
): Boolean = deviceId.isNotBlank() && hasAddress && deviceId != selfId

/**
 * 独立于 WebServer 的服务发现（坑位 PIT-013：必须显式 start()）。
 *
 * 与 Web 服务的 mDNS 注册解耦：即使 Web 服务关闭，只要同步开启，
 * 这里也独立注册并发现对端。使用独立的服务类型避免与 Web 服务混淆。
 *
 * TXT 记录携带稳定 deviceId：设备名可随意填写、可被冒充，
 * deviceId 安装时生成且不可改，是「确认对端是谁」的唯一可信标识。
 */
class SyncDiscovery(
    private val context: Context,
) {
    companion object {
        const val SERVICE_TYPE = "_rikka-sync._tcp.local."
        const val DEFAULT_SERVICE_NAME = "rikkahub-sync"
        private const val TXT_DEVICE_ID = "id"
        private const val TXT_VERSION = "v"
    }

    private var jmdns: JmDNS? = null
    private var multicastLock: WifiManager.MulticastLock? = null
    private var listener: ServiceListener? = null
    /** 内部作用域：仅服务于发现刷新循环，生命周期与 start/stop 一致，不对外注入 */
    private val refreshScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    /** 第二/第三发现通路：UDP 定向广播 + Android NSD，结果都汇聚到同一个 peers 池 */
    private val udpDiscovery = UdpBroadcastDiscovery(context, refreshScope)
    private val nsdDiscovery = NsdDiscovery(context)
    /** 本机稳定 deviceId：用于把自己从发现结果里排除，避免自设备被当成对端 */
    @Volatile
    private var selfId: String = ""
    private var refreshJob: Job? = null
    private var enumerateJob: Job? = null
    /** 每个 peer 连续重解析失败次数，用于剔除换了端口/已下线的陈旧记录 */
    private val peerMisses = ConcurrentHashMap<String, AtomicInteger>()

    /** mDNS 回调、刷新协程、同步客户端会跨线程读写；用并发 Map 避免 ConcurrentModificationException */
    private val _peers = ConcurrentHashMap<String, PeerInfo>()
    val peers: Map<String, PeerInfo> get() = _peers

    data class PeerInfo(
        val name: String,
        val deviceId: String,
        val address: String,
        val port: Int,
        val lastSeen: Long = System.currentTimeMillis(),
    )

    var onPeerChanged: ((PeerInfo) -> Unit)? = null
    var onPeerRemoved: ((String) -> Unit)? = null
    @Volatile
    var started: Boolean = false
        private set

    /** 显式启动：注册自身服务 + 监听对端 */
    suspend fun start(port: Int, deviceName: String, deviceId: String): Boolean = withContext(Dispatchers.IO) {
        if (started) {
            Log.w(TAG, "start: already started")
            return@withContext true
        }
        selfId = deviceId
        try {
            val wifiManager = context.applicationContext
                .getSystemService(Context.WIFI_SERVICE) as? WifiManager
            multicastLock = wifiManager?.createMulticastLock("rikkahub-sync-lock")?.apply {
                setReferenceCounted(true)
                acquire()
            }

            val address = getLocalIpAddress()
            if (address == null) {
                Log.e(TAG, "start: no local IP (not on WiFi?)")
                releaseLock()
                return@withContext false
            }

            val mdns = JmDNS.create(address, deviceName)
            jmdns = mdns

            // 注册自身：TXT 记录带稳定 deviceId + 版本号
            val info = javax.jmdns.ServiceInfo.create(
                SERVICE_TYPE,
                deviceName.ifBlank { DEFAULT_SERVICE_NAME },
                port,
                0,
                0,
                mapOf(TXT_DEVICE_ID to deviceId, TXT_VERSION to "2"),
            )
            mdns.registerService(info)

            // 发现对端（坑位 PIT-013 的核心：显式 addServiceListener）
            val svcListener = object : ServiceListener {
                override fun serviceAdded(event: ServiceEvent) {
                    // serviceAdded 的 info 还没有 TXT 记录（拿不到 deviceId），此时入池会
                    // 产生 id 为空的"假 peer"，与配对 id 永不匹配 → 对端不可达。
                    // 主动请求完整解析，等 serviceResolved 再入池。
                    mdns.requestServiceInfo(SERVICE_TYPE, event.name, true, 3_000L)
                }

                override fun serviceRemoved(event: ServiceEvent) {
                    // _peers 以 deviceId 为 key；serviceRemoved 只有 name，按 name 反查
                    val removed = _peers.entries.firstOrNull { it.value.name == event.name }?.key
                        ?: return
                    _peers.remove(removed)
                    peerMisses.remove(removed)
                    onPeerRemoved?.invoke(removed)
                }

                override fun serviceResolved(event: ServiceEvent) {
                    updatePeer(event.info)
                }
            }
            listener = svcListener
            mdns.addServiceListener(SERVICE_TYPE, svcListener)

            // 第二/第三发现通路：UDP 定向广播 + Android NSD，结果汇聚到同一个 peers 池。
            // JmDNS 组播在 AP 隔离/ROM 后台限制下会失效，这两路是可靠兜底。
            udpDiscovery.selfId = deviceId
            udpDiscovery.onPeerFound = { n, id, addr, p -> acceptExternalPeer(n, id, addr, p) }
            udpDiscovery.start(deviceName, port)
            nsdDiscovery.selfId = deviceId
            nsdDiscovery.onPeerFound = { n, id, addr, p -> acceptExternalPeer(n, id, addr, p) }
            nsdDiscovery.start()

            started = true
            refreshJob = refreshScope.launch { refreshLoop() }
            enumerateJob = refreshScope.launch { enumerateLoop() }
            Log.i(TAG, "start: registered $deviceName:$port id=$deviceId on $SERVICE_TYPE (mdns+udp+nsd)")
            true
        } catch (e: Exception) {
            Log.e(TAG, "start failed", e)
            stop()
            false
        }
    }

    /**
     * 周期性强制重解析已知 peer：mDNS 缓存可能保留对端重启前的旧端口，
     * 导致同步请求一直打到陈旧地址超时（截图里 :46347 超时即此类）。
     * requestComplete=true 触发即时查询刷新缓存；地址/端口变化经 updatePeer 幂等推送。
     */
    private suspend fun refreshLoop() {
        while (refreshScope.isActive) {
            delay(REFRESH_INTERVAL_MS)
            val mdns = jmdns ?: continue
            // 以 deviceId 为 key，重解析仍按服务名（info.name）查
            for ((id, peer) in _peers.toList()) {
                val info = runCatching {
                    mdns.getServiceInfo(SERVICE_TYPE, peer.name, true, 2_000L)
                }.getOrNull()
                if (info == null || info.inetAddresses.isNullOrEmpty()) {
                    val misses = peerMisses.computeIfAbsent(id) { AtomicInteger(0) }.incrementAndGet()
                    if (misses >= PEER_MAX_MISSES && _peers.remove(id) != null) {
                        peerMisses.remove(id)
                        onPeerRemoved?.invoke(id)
                        Log.w(TAG, "peer removed (stale): ${peer.name} after $misses misses")
                    }
                    continue
                }
                peerMisses[id]?.set(0)
                updatePeer(info)
            }
        }
    }

    /**
     * 主动周期性枚举网络上的服务（list(type, timeout) 会发 mDNS 查询并等待响应）。
     *
     * 解决"A 先开、B 十几分钟后才开就发现不了"：mDNS 的 announcement 是尽力而为，
     * 监听端若当时组播锁被释放或在省电，就收不到 B 的上线广播；只有重新查询才能拿到。
     * 每轮对发现结果逐个 requestServiceInfo 拿完整 TXT（deviceId），再走 updatePeer 入池。
     */
    private suspend fun enumerateLoop() {
        while (refreshScope.isActive) {
            delay(ENUMERATE_INTERVAL_MS)
            val mdns = jmdns ?: continue
            val infos = runCatching {
                mdns.list(SERVICE_TYPE, 2_000L)
            }.getOrDefault(emptyArray())
            for (info in infos) {
                // list 返回的 info 可能尚无完整 TXT，主动请求解析拿 deviceId
                val resolved = if (info.getPropertyString(TXT_DEVICE_ID).isNullOrBlank()) {
                    runCatching { mdns.getServiceInfo(SERVICE_TYPE, info.name, true, 2_000L) }.getOrNull()
                } else info
                if (resolved != null) updatePeer(resolved)
            }
        }
    }

    private fun updatePeer(info: javax.jmdns.ServiceInfo) {
        val addr = info.inetAddresses?.firstOrNull()?.hostAddress
        val deviceId = info.getPropertyString(TXT_DEVICE_ID).orEmpty()
        // 自设备 / 空 id / 无地址 一律不入池：
        // 自设备会造成"发现设备但对端不可达"，空 id 是 serviceAdded 未解析完的中间态。
        if (!shouldAcceptDiscoveredPeer(deviceId, addr != null, selfId)) return
        putPeer(
            name = info.name,
            deviceId = deviceId,
            address = addr!!,
            port = info.port,
            source = "mdns",
        )
    }

    /**
     * 三路发现（mDNS / UDP 广播 / NSD）共用的唯一入池口。
     * 统一做自设备过滤、幂等去重、回调 onPeerChanged，保证下游心跳/对账/SSE
     * 只认这一个 peers 池，发现通路对它们完全透明。
     */
    internal fun acceptExternalPeer(name: String, deviceId: String, address: String, port: Int) {
        if (!shouldAcceptDiscoveredPeer(deviceId, address.isNotBlank(), selfId)) return
        putPeer(name, deviceId, address, port, source = "external")
    }

    /**
     * 按稳定 deviceId 解析对端地址；三路发现都拿不到时，用上次成功连接过的缓存地址兜底。
     *
     * 这是"对端明明在线却显示不可达"的最后一道保险：AP 隔离/组播被丢时，
     * 发现池可能为空，但对端 HTTP 服务仍在旧地址上——缓存地址让心跳与对账仍可直达。
     * 缓存 IP 会随 WiFi 变化失效，但连不上时的代价只是一次超时，远好过直接判定离线。
     *
     * @param cachedAddress 配对记录里的 lastAddress，由调用方（持有 pairingStore）传入，
     *                      避免 discovery 反向依赖 pairingStore 形成 DI 环。
     */
    internal fun resolvePeer(
        peerId: String,
        cachedAddress: String = "",
        cachedPort: Int = 0,
        cachedName: String = "",
    ): PeerInfo? {
        _peers[peerId]?.let { return it }
        if (cachedAddress.isNotBlank() && cachedPort > 0) {
            return PeerInfo(
                name = cachedName.ifBlank { peerId.take(8) },
                deviceId = peerId,
                address = cachedAddress,
                port = cachedPort,
                lastSeen = 0L, // 标记为缓存来源，UI 可据此区分
            )
        }
        return null
    }

    private fun putPeer(name: String, deviceId: String, address: String, port: Int, source: String) {
        val peer = PeerInfo(name, deviceId, address, port)
        // key 用稳定 deviceId 而非可能被改的服务名：两台设备同名也不会互相覆盖
        val prev = _peers[deviceId]
        // 幂等：地址/端口/名字都没变就不回调，避免周期性发现反复触发 UI 刷新与对账
        if (prev != null && prev.address == peer.address && prev.port == peer.port && prev.name == peer.name) {
            return
        }
        _peers[deviceId] = peer
        onPeerChanged?.invoke(peer)
        if (prev != null) {
            Log.i(TAG, "peer updated ($source): ${peer.name}@${peer.address}:${peer.port} (was ${prev.address}:${prev.port})")
        } else {
            Log.i(TAG, "peer found ($source): ${peer.name}@${peer.address}:${peer.port} id=${peer.deviceId}")
        }
    }

    suspend fun stop() = withContext(Dispatchers.IO) {
        refreshJob?.cancel()
        refreshJob = null
        enumerateJob?.cancel()
        enumerateJob = null
        peerMisses.clear()
        udpDiscovery.stop()
        nsdDiscovery.stop()
        runCatching {
            listener?.let { jmdns?.removeServiceListener(SERVICE_TYPE, it) }
            jmdns?.unregisterAllServices()
            jmdns?.close()
        }.onFailure { Log.w(TAG, "stop cleanup failed", it) }
        listener = null
        jmdns = null
        _peers.clear()
        releaseLock()
        started = false
        Log.i(TAG, "stop: done")
    }

    private fun releaseLock() {
        runCatching {
            if (multicastLock?.isHeld == true) multicastLock?.release()
        }.onFailure { Log.w(TAG, "release lock failed", it) }
        multicastLock = null
    }

    private fun getLocalIpAddress(): InetAddress? = try {
        val wifiManager = context.applicationContext
            .getSystemService(Context.WIFI_SERVICE) as? WifiManager
        val ipInt = wifiManager?.connectionInfo?.ipAddress ?: return null
        if (ipInt == 0) return null
        InetAddress.getByAddress(
            byteArrayOf(
                (ipInt and 0xff).toByte(),
                (ipInt shr 8 and 0xff).toByte(),
                (ipInt shr 16 and 0xff).toByte(),
                (ipInt shr 24 and 0xff).toByte(),
            )
        )
    } catch (e: Exception) {
        Log.e(TAG, "getLocalIpAddress failed", e)
        null
    }
}
