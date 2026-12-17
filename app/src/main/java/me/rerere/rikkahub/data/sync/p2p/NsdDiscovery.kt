package me.rerere.rikkahub.data.sync.p2p

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.os.Build
import android.util.Log
import java.net.InetAddress

private const val TAG = "NsdDiscovery"

/**
 * Android NSD 发现（mDNS 之外的第三发现通路，系统级实现）。
 *
 * 与 JmDNS 的关系：两者都基于 mDNS 协议，但 JmDNS 是用户态实现、依赖 MulticastLock，
 * 在某些 ROM 上被后台策略限制；NSD 是系统服务，走系统网络栈，送达路径不同。
 * 双实现并存能覆盖"JmDNS 收不到但 NSD 能收到"的设备。二者结果都汇聚到统一 peers 池。
 *
 * 发现的服务类型与 [SyncDiscovery.SERVICE_TYPE] 一致（去掉 .local. 后缀供 NSD 用）。
 * TXT 记录里的 id 字段是稳定 deviceId，用于过滤自身。
 */
internal class NsdDiscovery(
    private val context: Context,
) {
    companion object {
        // NSD 用不含 .local. 的类型；JmDNS 注册的是 _rikka-sync._tcp.local.
        const val NSD_SERVICE_TYPE = "_rikka-sync._tcp"
        private const val TXT_DEVICE_ID = "id"
    }

    var onPeerFound: ((name: String, deviceId: String, address: String, port: Int) -> Unit)? = null
    @Volatile
    var selfId: String = ""

    private var nsdManager: NsdManager? = null
    private var discoverListener: NsdManager.DiscoveryListener? = null
    /** 正在解析的 service，避免同一服务重复 resolve */
    private val resolving = java.util.Collections.newSetFromMap(
        java.util.concurrent.ConcurrentHashMap<NsdServiceInfo, Boolean>()
    )
    @Volatile
    private var running = false

    fun start() {
        if (running) return
        running = true
        nsdManager = context.getSystemService(Context.NSD_SERVICE) as? NsdManager
        val manager = nsdManager
        if (manager == null) {
            Log.w(TAG, "NSD service unavailable")
            running = false
            return
        }
        val listener = object : NsdManager.DiscoveryListener {
            override fun onDiscoveryStarted(serviceType: String?) {
                Log.i(TAG, "discovery started: $serviceType")
            }

            override fun onStartDiscoveryFailed(serviceType: String?, errorCode: Int) {
                Log.w(TAG, "start discovery failed: $errorCode")
                runCatching { manager.stopServiceDiscovery(this) }
            }

            override fun onServiceFound(service: NsdServiceInfo?) {
                if (service == null || service.serviceType != NSD_SERVICE_TYPE) return
                if (!resolving.add(service)) return
                manager.resolveService(service, object : NsdManager.ResolveListener {
                    override fun onResolveFailed(serviceInfo: NsdServiceInfo?, errorCode: Int) {
                        resolving.remove(serviceInfo)
                        // 解析失败常见（对端刚重启/正在重注册），交给下一轮发现重试
                    }

                    override fun onServiceResolved(serviceInfo: NsdServiceInfo?) {
                        resolving.remove(serviceInfo)
                        if (serviceInfo == null) return
                        val deviceId = readTxt(serviceInfo, TXT_DEVICE_ID).orEmpty()
                        val address: InetAddress? = serviceInfo.host
                        if (deviceId.isBlank() || deviceId == selfId || address == null) return
                        val host = address.hostAddress ?: return
                        onPeerFound?.invoke(
                            serviceInfo.serviceName,
                            deviceId,
                            host,
                            serviceInfo.port,
                        )
                    }
                })
            }

            override fun onServiceLost(service: NsdServiceInfo?) {
                // 移除交给 SyncDiscovery 的 staleness 剔除逻辑统一管理，这里不重复处理
            }

            override fun onDiscoveryStopped(serviceType: String?) {
                Log.i(TAG, "discovery stopped")
            }

            override fun onStopDiscoveryFailed(serviceType: String?, errorCode: Int) {
                Log.w(TAG, "stop discovery failed: $errorCode")
            }
        }
        discoverListener = listener
        try {
            manager.discoverServices(NSD_SERVICE_TYPE, NsdManager.PROTOCOL_DNS_SD, listener)
        } catch (e: Exception) {
            Log.w(TAG, "discoverServices failed: ${e.message}")
            running = false
        }
    }

    private fun readTxt(service: NsdServiceInfo, key: String): String? = runCatching {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            service.attributes?.get(key)?.let { String(it, Charsets.UTF_8) }
        } else {
            // API 33 以下 getAttributes() 返回 Map<String, ByteArray>
            @Suppress("DEPRECATION", "UNCHECKED_CAST")
            val attrs = NsdServiceInfo::class.java.getMethod("getAttributes")
                .invoke(service) as? Map<String, ByteArray>
            attrs?.get(key)?.let { String(it, Charsets.UTF_8) }
        }
    }.getOrNull()

    fun stop() {
        running = false
        val manager = nsdManager
        val listener = discoverListener
        if (manager != null && listener != null) {
            runCatching { manager.stopServiceDiscovery(listener) }
                .onFailure { Log.w(TAG, "stop discovery error: ${it.message}") }
        }
        discoverListener = null
        nsdManager = null
        resolving.clear()
    }
}
