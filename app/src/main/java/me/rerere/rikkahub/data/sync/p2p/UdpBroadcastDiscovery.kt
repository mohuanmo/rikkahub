package me.rerere.rikkahub.data.sync.p2p

import android.content.Context
import android.net.ConnectivityManager
import android.net.LinkAddress
import android.util.Log
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.SocketTimeoutException
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentHashMap

private const val TAG = "UdpBroadcastDiscovery"

/**
 * UDP 定向广播发现（mDNS 之外的第二发现通路）。
 *
 * 为什么需要：mDNS 依赖组播，AP 隔离 / 2.4G-5G 分频 / ROM 后台丢 MulticastLock 时都会失效，
 * 表现为"对端 HTTP 服务明明在线，心跳却因 discovery.peers 里没有地址而判不可达"。
 * UDP 广播走的是子网定向广播（不是被 Android 11+ 限制的 255.255.255.255），
 * 在普通 WiFi 下送达率远高于组播，是 mDNS 的强力兜底。
 *
 * 协议极简（只发现，不传业务数据）：广播一个 UTF-8 文本帧
 *   RIKKA_SYNC_V1|设备名|deviceId|端口
 * 监听方收到后校验 magic + 过滤自身/空 id，把对方写入统一 peers 池。
 * 端口仍是同步服务随机端口，不带任何密钥或对话内容。
 */
internal class UdpBroadcastDiscovery(
    private val context: Context,
    private val scope: CoroutineScope,
) {
    companion object {
        const val UDP_PORT = 45871
        private const val MAGIC = "RIKKA_SYNC_V1|"
        private const val SEPARATOR = '|'
        /** 未连上时加快扫描：广播+监听间隔压到 1.5s，晚开启的一端能更快被对端发现 */
        private const val BROADCAST_INTERVAL_MS = 1_500L
        private const val SOCKET_TIMEOUT_MS = 800
    }

    /** 由 SyncDiscovery 注入：把发现的 peer 写入统一池，签名与 mDNS 的 updatePeer 对齐 */
    var onPeerFound: ((name: String, deviceId: String, address: String, port: Int) -> Unit)? = null
    @Volatile
    var selfId: String = ""

    @Volatile
    private var running = false
    private var recvSocket: DatagramSocket? = null
    private var sendSocket: DatagramSocket? = null
    private var recvJob: Job? = null
    private var sendJob: Job? = null

    /** 已广播过且在本轮窗口内收到的设备，避免每 1.5s 刷一次 UI */
    private val lastNotify = ConcurrentHashMap<String, Long>()

    fun start(deviceName: String, port: Int) {
        if (running) return
        running = true
        try {
            recvSocket = DatagramSocket(null).apply {
                reuseAddress = true
                bind(InetSocketAddress(UDP_PORT))
                soTimeout = SOCKET_TIMEOUT_MS
            }
            sendSocket = DatagramSocket().apply { broadcast = true }
            recvJob = scope.launch(Dispatchers.IO) { receiveLoop() }
            sendJob = scope.launch(Dispatchers.IO) { sendLoop(deviceName, port) }
            Log.i(TAG, "started on udp $UDP_PORT")
        } catch (e: Exception) {
            Log.e(TAG, "start failed", e)
            stop()
        }
    }

    /** 接收循环：soTimeout 让阻塞 receive 周期性返回，从而能检查 running 标志优雅退出 */
    private suspend fun receiveLoop() {
        val socket = recvSocket ?: return
        val buf = ByteArray(512)
        while (running && scope.isActive) {
            try {
                val packet = DatagramPacket(buf, buf.size)
                socket.receive(packet)
                val frame = String(packet.data, packet.offset, packet.length, StandardCharsets.UTF_8)
                parseFrame(frame)?.let { (name, id, peerPort) ->
                    if (id == selfId) return@let // 过滤自身
                    val address = packet.address.hostAddress ?: return@let
                    val now = System.currentTimeMillis()
                    val key = "$id@$address:$peerPort"
                    val prev = lastNotify[key] ?: 0L
                    // 同一地址+端口 5 秒内只回调一次，避免高频刷 UI
                    if (now - prev < 5_000L) return@let
                    lastNotify[key] = now
                    onPeerFound?.invoke(name, id, address, peerPort)
                }
            } catch (_: SocketTimeoutException) {
                // 预期的周期性超时，继续下一轮
            } catch (e: Exception) {
                if (running) Log.w(TAG, "receive error: ${e.message}")
            }
        }
    }

    private suspend fun sendLoop(deviceName: String, port: Int) {
        val socket = sendSocket ?: return
        val frame = "$MAGIC${sanitize(deviceName)}|${sanitize(selfId)}|$port"
        val payload = frame.toByteArray(StandardCharsets.UTF_8)
        while (running && scope.isActive) {
            try {
                val targets = broadcastAddresses()
                for (addr in targets) {
                    val packet = DatagramPacket(payload, payload.size, addr, UDP_PORT)
                    socket.send(packet)
                }
            } catch (e: Exception) {
                if (running) Log.w(TAG, "broadcast error: ${e.message}")
            }
            delay(BROADCAST_INTERVAL_MS)
        }
    }

    /** 解析 RIKKA_SYNC_V1|name|id|port，格式错误返回 null */
    private fun parseFrame(frame: String): Triple<String, String, Int>? {
        if (!frame.startsWith(MAGIC)) return null
        val rest = frame.removePrefix(MAGIC)
        val parts = rest.split(SEPARATOR, limit = 3)
        if (parts.size != 3) return null
        val name = parts[0]
        val id = parts[1]
        val port = parts[2].toIntOrNull() ?: return null
        if (id.isBlank() || port !in 1..65535) return null
        return Triple(name, id, port)
    }

    private fun sanitize(s: String): String = s.replace(SEPARATOR, ' ').replace('\n', ' ').trim()

    /**
     * 计算子网定向广播地址：(ip & mask) | (~mask)。
     * Android 11+ 对 255.255.255.255 有限制，必须用定向广播。
     * 拿不到掩码时退化为 255.255.255.255（部分设备仍可用）。
     */
    private fun broadcastAddresses(): List<InetAddress> {
        val result = mutableListOf<InetAddress>()
        val cm = context.getSystemService(ConnectivityManager::class.java)
        val linkAddress = cm?.activeNetwork?.let { network -> cm.getLinkAddress(network) }
        if (linkAddress != null) {
            val ip = linkAddress.address
            val prefix = linkAddress.prefixLength
            if (ip is InetAddress && prefix in 0..32) {
                val ipInt = java.nio.ByteBuffer.wrap(ip.address).int
                val mask = if (prefix == 0) 0 else (-1 shl (32 - prefix))
                val broadcast = (ipInt and mask) or mask.inv()
                val bytes = byteArrayOf(
                    (broadcast shr 24).toByte(),
                    (broadcast shr 16).toByte(),
                    (broadcast shr 8).toByte(),
                    broadcast.toByte(),
                )
                runCatching { result += InetAddress.getByAddress(bytes) }
            }
        }
        if (result.isEmpty()) {
            runCatching { result += InetAddress.getByName("255.255.255.255") }
        }
        return result.distinct()
    }

    private fun ConnectivityManager.getLinkAddress(network: android.net.Network): LinkAddress? =
        runCatching { getLinkProperties(network)?.linkAddresses?.firstOrNull() }.getOrNull()

    fun stop() {
        running = false
        recvJob?.cancel()
        recvJob = null
        sendJob?.cancel()
        sendJob = null
        runCatching { recvSocket?.close() }
        runCatching { sendSocket?.close() }
        recvSocket = null
        sendSocket = null
        lastNotify.clear()
        Log.i(TAG, "stopped")
    }
}
