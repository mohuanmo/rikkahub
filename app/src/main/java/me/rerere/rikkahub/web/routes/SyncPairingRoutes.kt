package me.rerere.rikkahub.web.routes

import io.ktor.http.HttpStatusCode
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import kotlinx.serialization.Serializable
import me.rerere.rikkahub.data.sync.p2p.SyncPairingStore

/**
 * 配对 API：匿名可达（建立信任前无法鉴权）。
 *
 * - GET  /pair/identity              读取对端 deviceId / 名称，供 B 确认「连的是谁」
 * - POST /pair/complete              提交 A 屏幕上的 6 位码，双向建立配对并返回共享密钥
 * - GET  /pair/pending               查询本机是否已生成有效配对码（UI 用）
 *
 * 安全边界：这些接口不读写任何对话数据，只做身份协商；
 * 一旦配对建立，真正的同步接口（/sync 前缀）必须由 SyncAuth 签名校验。
 */
fun Route.syncPairingRoutes(store: SyncPairingStore, selfNameProvider: () -> String) {
    get("/pair/identity") {
        call.respond(
            PairIdentityResponse(
                deviceId = store.selfId,
                deviceName = selfNameProvider(),
                alreadyPaired = store.paired() != null,
            )
        )
    }

    get("/pair/pending") {
        val s = store.state.value
        call.respond(
            PairPendingResponse(
                waiting = s.code.isNotBlank() && s.codeExpiresAt > System.currentTimeMillis(),
                expiresInSec = if (s.codeExpiresAt > 0) ((s.codeExpiresAt - System.currentTimeMillis()) / 1000).toInt() else 0,
            )
        )
    }

    post("/pair/complete") {
        val body = call.receive<PairCompleteRequest>()
        val pairing = store.consume(body.code, body.deviceId, body.deviceName)
        if (pairing == null) {
            call.respond(
                HttpStatusCode.Unauthorized,
                PairCompleteResponse(
                    ok = false,
                    deviceId = store.selfId,
                    deviceName = selfNameProvider(),
                    secret = "",
                    message = store.state.value.lastError.ifBlank { "配对失败" },
                ),
            )
            return@post
        }
        call.respond(
            PairCompleteResponse(
                ok = true,
                deviceId = store.selfId,
                deviceName = selfNameProvider(),
                secret = pairing.secret,
                message = "配对成功",
            )
        )
    }
}

@Serializable
data class PairIdentityResponse(
    val deviceId: String,
    val deviceName: String,
    val alreadyPaired: Boolean,
)

@Serializable
data class PairPendingResponse(
    val waiting: Boolean,
    val expiresInSec: Int,
)

@Serializable
data class PairCompleteRequest(
    val code: String,
    val deviceId: String,
    val deviceName: String,
)

@Serializable
data class PairCompleteResponse(
    val ok: Boolean,
    val deviceId: String,
    val deviceName: String,
    val secret: String,
    val message: String,
)
