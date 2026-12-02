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
import javax.jmdns.JmDNS
import javax.jmdns.ServiceEvent
import javax.jmdns.ServiceListener

private const val TAG = "SyncDiscovery"
/** 强制重解析周期：对端重启换随机端口后，靠它刷新 mDNS 缓存里的陈旧地址 */
private const val REFRESH_INTERVAL_MS = 6_000L
/** 连续重解析失败达到此次数即剔除陈旧 peer（约 36s），避免一直打旧端口超时 */
private const val PEER_MAX_MISSES = 6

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
    private var refreshJob: Job? = null
    /** 每个 peer 连续重解析失败次数，用于剔除换了端口/已下线的陈旧记录 */
    private val peerMisses = mutableMapOf<String, Int>()

    private val _peers = mutableMapOf<String, PeerInfo>()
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
                    mdns.getServiceInfo(SERVICE_TYPE, event.name)?.let { updatePeer(it) }
                }

                override fun serviceRemoved(event: ServiceEvent) {
                    _peers.remove(event.name)
                    onPeerRemoved?.invoke(event.name)
                }

                override fun serviceResolved(event: ServiceEvent) {
                    updatePeer(event.info)
                }
            }
            listener = svcListener
            mdns.addServiceListener(SERVICE_TYPE, svcListener)

            started = true
            refreshJob = refreshScope.launch { refreshLoop() }
            Log.i(TAG, "start: registered $deviceName:$port id=$deviceId on $SERVICE_TYPE")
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
            val names = _peers.keys.toList()
            for (name in names) {
                val info = runCatching {
                    mdns.getServiceInfo(SERVICE_TYPE, name, true, 2_000L)
                }.getOrNull()
                if (info == null || info.inetAddresses.isNullOrEmpty()) {
                    val misses = (peerMisses[name] ?: 0) + 1
                    peerMisses[name] = misses
                    if (misses >= PEER_MAX_MISSES && _peers.remove(name) != null) {
                        onPeerRemoved?.invoke(name)
                        Log.w(TAG, "peer removed (stale): $name after $misses misses")
                    }
                    continue
                }
                peerMisses[name] = 0
                updatePeer(info)
            }
        }
    }

    private fun updatePeer(info: javax.jmdns.ServiceInfo) {
        val addr = info.inetAddresses?.firstOrNull()?.hostAddress ?: return
        val peer = PeerInfo(
            name = info.name,
            deviceId = info.getPropertyString(TXT_DEVICE_ID).orEmpty(),
            address = addr,
            port = info.port,
        )
        val prev = _peers[info.name]
        // 幂等：地址/端口/身份都没变就不回调，避免 6s 一次的重解析反复触发 UI 刷新与对账
        if (prev != null && prev.address == peer.address && prev.port == peer.port && prev.deviceId == peer.deviceId) {
            return
        }
        _peers[info.name] = peer
        onPeerChanged?.invoke(peer)
        if (prev != null) {
            Log.i(TAG, "peer updated: ${peer.name}@${peer.address}:${peer.port} (was ${prev.address}:${prev.port})")
        } else {
            Log.i(TAG, "peer found: ${peer.name}@${peer.address}:${peer.port} id=${peer.deviceId}")
        }
    }

    suspend fun stop() = withContext(Dispatchers.IO) {
        refreshJob?.cancel()
        refreshJob = null
        peerMisses.clear()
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
