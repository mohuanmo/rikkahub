package me.rerere.rikkahub.data.sync.p2p

import android.content.Context
import android.util.Base64
import android.util.Log
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.security.SecureRandom
import java.util.UUID

private const val TAG = "SyncPairingStore"
private const val PREFS_NAME = "rikkahub_sync_pairing"
private const val KEY_SELF_ID = "self_id"
private const val KEY_PEER_ID = "peer_id"
private const val KEY_PEER_NAME = "peer_name"
private const val KEY_SECRET = "secret"
private const val KEY_PAIRED_AT = "paired_at"
private const val KEY_PEER_ADDRESS = "peer_address"
private const val KEY_PEER_PORT = "peer_port"
private const val KEY_PENDING_CODE = "pending_code"
private const val KEY_PENDING_SECRET = "pending_secret"
private const val KEY_PENDING_EXPIRES = "pending_expires"
private const val KEY_PENDING_ATTEMPTS = "pending_attempts"

private const val PAIR_TTL_MS = 5 * 60 * 1000L
private const val MAX_ATTEMPTS = 5

/**
 * 双设备同步的身份与配对状态。
 *
 * 关键安全约束（用户要求）：
 * - 设备身份 [selfId] 安装时生成一次，持久化，且**不写进 Settings**，
 *   因此不会被原版备份 ZIP 导出/覆盖，保持备份兼容。
 * - 只支持一对设备：配对记录被新配对覆盖时，旧设备立即失去访问权限。
 * - 配对码一次性、5 分钟有效、最多试错 5 次；配对码不落日志。
 * - 共享密钥只存在本机 SharedPreferences，不进备份、不进 mDNS 广播。
 */
class SyncPairingStore(context: Context) {
    private val prefs = context.applicationContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
    private val random = SecureRandom()

    val selfId: String

    data class Pairing(
        val peerId: String,
        val peerName: String,
        val secret: String,
        val pairedAt: Long,
        /** 上次成功发现/连接到的对端地址与端口，作为组播失效时的直连兜底 */
        val lastAddress: String = "",
        val lastPort: Int = 0,
    )

    data class UiState(
        val selfId: String = "",
        val peerId: String = "",
        val peerName: String = "",
        val paired: Boolean = false,
        val code: String = "",
        val codeExpiresAt: Long = 0L,
        val lastError: String = "",
    )

    private val _state = MutableStateFlow(UiState())
    val state: StateFlow<UiState> = _state.asStateFlow()

    init {
        var id = prefs.getString(KEY_SELF_ID, null)
        if (id.isNullOrBlank()) {
            id = UUID.randomUUID().toString()
            prefs.edit().putString(KEY_SELF_ID, id).apply()
            Log.i(TAG, "generated device id")
        }
        selfId = id
        publish()
    }

    fun paired(): Pairing? {
        val peerId = prefs.getString(KEY_PEER_ID, null) ?: return null
        val secret = prefs.getString(KEY_SECRET, null) ?: return null
        return Pairing(
            peerId = peerId,
            peerName = prefs.getString(KEY_PEER_NAME, "") ?: "",
            secret = secret,
            pairedAt = prefs.getLong(KEY_PAIRED_AT, 0L),
            lastAddress = prefs.getString(KEY_PEER_ADDRESS, "") ?: "",
            lastPort = prefs.getInt(KEY_PEER_PORT, 0),
        )
    }

    /**
     * 记录对端最近一次可用的地址与端口（发现成功或心跳/对账连通用）。
     * 只更新已配对的对端，避免被未配对设备的广播污染。
     */
    @Synchronized
    fun rememberPeerEndpoint(peerId: String, address: String, port: Int) {
        if (peerId != paired()?.peerId || address.isBlank() || port <= 0) return
        prefs.edit()
            .putString(KEY_PEER_ADDRESS, address)
            .putInt(KEY_PEER_PORT, port)
            .apply()
    }

    fun isPairedWith(id: String): Boolean {
        if (id.isBlank()) return false
        return paired()?.peerId == id
    }

    /** 本机发起配对：生成 6 位码 + 一次性共享密钥，返回码给 UI 显示 */
    @Synchronized
    fun beginPairing(): String {
        val code = (random.nextInt(900_000) + 100_000).toString()
        val bytes = ByteArray(32).also { random.nextBytes(it) }
        val secret = Base64.encodeToString(bytes, Base64.NO_WRAP)
        prefs.edit()
            .putString(KEY_PENDING_CODE, code)
            .putString(KEY_PENDING_SECRET, secret)
            .putLong(KEY_PENDING_EXPIRES, System.currentTimeMillis() + PAIR_TTL_MS)
            .putInt(KEY_PENDING_ATTEMPTS, 0)
            .apply()
        publish()
        Log.i(TAG, "pairing started (code withheld from log)")
        return code
    }

    fun cancelPending() {
        clearPending()
        publish()
    }

    /**
     * 对端提交配对码。校验通过后保存配对记录，返回配对结果（含共享密钥）。
     * 错误码不写日志，只通过 [UiState.lastError] 回传 UI。
     */
    @Synchronized
    fun consume(code: String, peerId: String, peerName: String): Pairing? {
        val expected = prefs.getString(KEY_PENDING_CODE, null)
        val expires = prefs.getLong(KEY_PENDING_EXPIRES, 0L)
        val now = System.currentTimeMillis()
        if (expected.isNullOrBlank() || now > expires) {
            clearPending()
            updateError("配对码已过期，请重新发起")
            return null
        }
        if (code.trim() != expected) {
            val attempts = prefs.getInt(KEY_PENDING_ATTEMPTS, 0) + 1
            if (attempts >= MAX_ATTEMPTS) {
                clearPending()
                updateError("试错次数过多，配对码已作废")
            } else {
                prefs.edit().putInt(KEY_PENDING_ATTEMPTS, attempts).apply()
                updateError("配对码不正确，剩余 ${MAX_ATTEMPTS - attempts} 次")
            }
            return null
        }
        val secret = prefs.getString(KEY_PENDING_SECRET, null)
        if (secret.isNullOrBlank()) {
            clearPending()
            updateError("配对密钥缺失，请重新发起")
            return null
        }
        if (peerId == selfId) {
            updateError("不能与本机配对")
            return null
        }
        clearPending()
        savePairing(peerId, peerName, secret)
        Log.i(TAG, "paired with peer")
        return paired()
    }

    @Synchronized
    fun savePairing(peerId: String, peerName: String, secret: String) {
        prefs.edit()
            .putString(KEY_PEER_ID, peerId)
            .putString(KEY_PEER_NAME, peerName)
            .putString(KEY_SECRET, secret)
            .putLong(KEY_PAIRED_AT, System.currentTimeMillis())
            .apply()
        publish()
    }

    /** 解除配对：对端立即失去所有同步接口访问权限 */
    @Synchronized
    fun clear() {
        prefs.edit()
            .remove(KEY_PEER_ID)
            .remove(KEY_PEER_NAME)
            .remove(KEY_SECRET)
            .remove(KEY_PAIRED_AT)
            .remove(KEY_PEER_ADDRESS)
            .remove(KEY_PEER_PORT)
            .apply()
        clearPending()
        publish()
        Log.i(TAG, "pairing cleared")
    }

    private fun clearPending() {
        prefs.edit()
            .remove(KEY_PENDING_CODE)
            .remove(KEY_PENDING_SECRET)
            .remove(KEY_PENDING_EXPIRES)
            .remove(KEY_PENDING_ATTEMPTS)
            .apply()
    }

    private fun updateError(message: String) {
        _state.value = _state.value.copy(lastError = message)
    }

    private fun publish() {
        val p = paired()
        val code = prefs.getString(KEY_PENDING_CODE, null)
        val expires = prefs.getLong(KEY_PENDING_EXPIRES, 0L)
        val valid = !code.isNullOrBlank() && expires > System.currentTimeMillis()
        _state.value = UiState(
            selfId = selfId,
            peerId = p?.peerId.orEmpty(),
            peerName = p?.peerName.orEmpty(),
            paired = p != null,
            code = if (valid) code.orEmpty() else "",
            codeExpiresAt = if (valid) expires else 0L,
            lastError = _state.value.lastError,
        )
    }

    companion object {
        const val PAIR_TTL_SECONDS = (PAIR_TTL_MS / 1000).toInt()
    }
}
