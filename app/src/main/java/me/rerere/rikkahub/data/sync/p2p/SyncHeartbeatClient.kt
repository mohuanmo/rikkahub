package me.rerere.rikkahub.data.sync.p2p

import io.ktor.client.HttpClient
import io.ktor.client.engine.okhttp.OkHttp
import io.ktor.client.request.get
import io.ktor.client.statement.bodyAsBytes
import io.ktor.http.HttpMethod
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import me.rerere.rikkahub.web.routes.SyncHeartbeatResponse
import java.util.concurrent.TimeUnit

/**
 * 真实 HTTP 心跳探针。
 *
 * 与 SyncClient 拆开，避免 FailoverController -> SyncClient -> FailoverController 的 DI 环。
 * 心跳请求同样走 HMAC 签名 + AES-GCM 密文，响应解密成功才算对端存活。
 */
class SyncHeartbeatClient(
    private val discovery: SyncDiscovery,
    private val pairingStore: SyncPairingStore,
) {
    private val http = HttpClient(OkHttp) {
        engine {
            config {
                connectTimeout(2, TimeUnit.SECONDS)
                readTimeout(3, TimeUnit.SECONDS)
                writeTimeout(3, TimeUnit.SECONDS)
            }
        }
    }

    suspend fun ping(): Boolean = withContext(Dispatchers.IO) {
        val pairing = pairingStore.paired() ?: return@withContext false
        // 三路发现拿不到时用上次成功连接的缓存地址直连（AP 隔离/组播丢失兜底）
        val peer = discovery.resolvePeer(
            peerId = pairing.peerId,
            cachedAddress = pairing.lastAddress,
            cachedPort = pairing.lastPort,
            cachedName = pairing.peerName,
        ) ?: return@withContext false
        try {
            var stamp: SyncAuth.Stamp? = null
            val response = http.get("http://${peer.address}:${peer.port}/sync/heartbeat") {
                stamp = SyncAuth.apply(this, HttpMethod.Get, "/sync/heartbeat", pairingStore)
            }
            val s = stamp ?: return@withContext false
            SyncWire.decodeResponse(
                response.bodyAsBytes(),
                SyncHeartbeatResponse.serializer(),
                s,
                pairingStore,
            )
            // 心跳成功说明地址可用，记入缓存供发现失效时兜底
            pairingStore.rememberPeerEndpoint(pairing.peerId, peer.address, peer.port)
            true
        } catch (_: Exception) {
            false
        }
    }

    fun close() {
        http.close()
    }
}
