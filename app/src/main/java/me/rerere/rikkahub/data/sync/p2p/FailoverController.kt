package me.rerere.rikkahub.data.sync.p2p

import android.util.Log
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import me.rerere.rikkahub.data.datastore.SyncRole

private const val TAG = "FailoverController"

/**
 * 心跳与故障接管。
 *
 * - 双方互发心跳；超时用「差异化超时」：主设备超时更短、备设备更长，
 *   避免网络抖动时双方同时判定对方死亡导致双主。
 * - 真故障才由备设备把 epoch +1 升级为活跃设备；新 epoch 的 seq 从 1 开始，
 *   ACK 游标按 epoch 隔离（见坑位 PIT-001）。
 * - 接管后由上层用日志补差 + 对未完成会话发「续写」请求。
 */
class FailoverController(
    private val scope: CoroutineScope,
    private val selfName: () -> String,
    private val role: () -> SyncRole,
    private val timeoutSec: () -> Pair<Int, Int>, // primary, secondary
    private val heartbeat: suspend () -> Boolean, // 发送心跳并探测对端，返回对端是否存活
    private val onTakeover: suspend (newEpoch: Int) -> Unit,
) {
    data class State(
        val isActive: Boolean = false,
        val peerAlive: Boolean = false,
        val epoch: Int = 0,
        val lastHeartbeatAt: Long = 0L,
        val status: String = "idle",
    )

    private val _state = MutableStateFlow(State())
    val state: StateFlow<State> = _state.asStateFlow()

    @Volatile
    private var running = false
    private val missSeconds = java.util.concurrent.atomic.AtomicInteger(0)

    fun start() {
        if (running) return
        running = true
        scope.launch {
            while (isActive && running) {
                val alive = runCatching { heartbeat() }.getOrDefault(false)
                val now = System.currentTimeMillis()
                val (primaryTimeout, secondaryTimeout) = timeoutSec()
                val myTimeout = when (role()) {
                    SyncRole.PRIMARY -> primaryTimeout
                    SyncRole.SECONDARY -> secondaryTimeout
                    SyncRole.AUTO -> secondaryTimeout // 自动模式取较长者，更保守
                }
                _state.value = _state.value.copy(
                    peerAlive = alive,
                    lastHeartbeatAt = now,
                    status = if (alive) "healthy" else "peer_unreachable",
                )

                if (!alive) {
                    // 连续探测失败计数由 onMiss 累积；简化实现：单次超时不立即接管，
                    // 需连续多次（myTimeout 秒）才升级，进一步防抖动误判。
                    val missed = missSeconds.addAndGet(HEARTBEAT_INTERVAL_SEC)
                    if (missed >= myTimeout) {
                        if (!_state.value.isActive) {
                            val newEpoch = _state.value.epoch + 1
                            Log.w(TAG, "takeover: ${selfName()} epoch ${_state.value.epoch} -> $newEpoch")
                            runCatching { onTakeover(newEpoch) }
                                .onSuccess {
                                    _state.value = _state.value.copy(isActive = true, epoch = newEpoch, status = "active")
                                }
                                .onFailure { Log.e(TAG, "takeover failed", it) }
                        }
                    }
                } else {
                    missSeconds.set(0)
                }
                delay(HEARTBEAT_INTERVAL_SEC * 1000L)
            }
        }
    }

    fun stop() {
        running = false
        missSeconds.set(0)
    }

    fun markActive(epoch: Int) {
        _state.value = _state.value.copy(isActive = true, epoch = epoch, status = "active")
    }

    companion object {
        private const val HEARTBEAT_INTERVAL_SEC = 2
    }
}
