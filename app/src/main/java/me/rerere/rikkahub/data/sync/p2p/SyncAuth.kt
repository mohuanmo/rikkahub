package me.rerere.rikkahub.data.sync.p2p

import android.util.Base64
import android.util.Log
import io.ktor.client.request.HttpRequestBuilder
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.request.httpMethod
import io.ktor.server.request.path
import io.ktor.server.response.respond
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

private const val TAG = "SyncAuth"

/**
 * 同步端口鉴权：HMAC-SHA256 签名 + 时间戳窗口 + nonce 防重放。
 *
 * 签名串（换行分隔，避免歧义）：
 *   METHOD\nPATH\nTIMESTAMP_MS\nNONCE
 * 证明「请求来自持有共享密钥的已配对设备」，无需在链路上发密钥本身。
 * body 不进签名：同步数据走摘要/分块，首要目标是「陌生人连不上端口」。
 */
object SyncAuth {
    const val HEADER_DEVICE_ID = "X-Sync-Device-Id"
    const val HEADER_TS = "X-Sync-Ts"
    const val HEADER_NONCE = "X-Sync-Nonce"
    const val HEADER_SIG = "X-Sync-Sig"
    const val MAX_SKEW_MS = 60_000L

    private val seenNonces = ConcurrentHashMap<String, Long>()
    private const val NONCE_TTL_MS = 5 * 60_000L

    fun sign(secret: String, method: String, path: String, ts: Long, nonce: String): String {
        val payload = "$method\n$path\n$ts\n$nonce"
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(secret.toByteArray(Charsets.UTF_8), "HmacSHA256"))
        return Base64.encodeToString(mac.doFinal(payload.toByteArray(Charsets.UTF_8)), Base64.NO_WRAP)
    }

    /**
     * 一次请求的签名材料；AAD 用它把密文和这次请求绑定，防止密文被挪到别的请求重放。
     * 请求与响应共用同一份 stamp，因此响应也走同一 AEAD 上下文。
     */
    data class Stamp(
        val method: String,
        val path: String,
        val ts: Long,
        val nonce: String,
        val deviceId: String,
    ) {
        fun aad(): ByteArray = SyncCrypto.aad(method, path, ts, nonce, deviceId)
    }

    /** 客户端请求加签：找不到配对密钥时不加签，服务端会返回 401。返回 stamp 供 body 加解密绑定 AAD。 */
    fun apply(builder: HttpRequestBuilder, method: HttpMethod, path: String, store: SyncPairingStore): Stamp? {
        val pairing = store.paired() ?: return null
        val ts = System.currentTimeMillis()
        val nonce = UUID.randomUUID().toString()
        builder.headers.append(HEADER_DEVICE_ID, store.selfId)
        builder.headers.append(HEADER_TS, ts.toString())
        builder.headers.append(HEADER_NONCE, nonce)
        builder.headers.append(HEADER_SIG, sign(pairing.secret, method.value, path, ts, nonce))
        return Stamp(method.value, path, ts, nonce, store.selfId)
    }

    fun verify(call: ApplicationCall, store: SyncPairingStore): Boolean {
        val deviceId = call.request.headers[HEADER_DEVICE_ID] ?: return false
        val tsRaw = call.request.headers[HEADER_TS] ?: return false
        val nonce = call.request.headers[HEADER_NONCE] ?: return false
        val sig = call.request.headers[HEADER_SIG] ?: return false

        val pairing = store.paired() ?: return false
        if (!MessageDigest.isEqual(deviceId.toByteArray(), pairing.peerId.toByteArray())) {
            Log.w(TAG, "reject: unknown device id")
            return false
        }
        val ts = tsRaw.toLongOrNull() ?: return false
        if (kotlin.math.abs(System.currentTimeMillis() - ts) > MAX_SKEW_MS) {
            Log.w(TAG, "reject: timestamp out of window")
            return false
        }
        val now = System.currentTimeMillis()
        seenNonces.entries.removeIf { now - it.value > NONCE_TTL_MS }
        if (seenNonces.putIfAbsent(nonce, now) != null) {
            Log.w(TAG, "reject: replayed nonce")
            return false
        }
        val method = call.request.httpMethod.value
        val path = call.request.path()
        val expected = sign(pairing.secret, method, path, ts, nonce)
        if (!MessageDigest.isEqual(expected.toByteArray(), sig.toByteArray())) {
            Log.w(TAG, "reject: bad signature on $path")
            return false
        }
        return true
    }
}

/** 路由内显式鉴权校验：失败时回 401 并返回 false，调用方直接 return@get/post */
suspend fun ApplicationCall.requirePairing(store: SyncPairingStore): Boolean {
    if (SyncAuth.verify(this, store)) return true
    respond(HttpStatusCode.Unauthorized, "未配对设备禁止访问")
    return false
}
