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
 * 心跳状态去抖器：只有连续成功/失败达到阈值才翻转在线状态。
 *
 * 为什么需要：同步期间 mDNS 发现回调、对账成功/失败、HTTP 心跳各写一次 peerAlive，
 * 单次心跳抖动或 discovery 缓存刷新就会把 UI 从“在线/不可达”来回切。
 * 这里把在线判定收敛成单一状态机：心跳连续 [SUCCESS_THRESHOLD] 次成功才上线，
 * 连续 [FAILURE_THRESHOLD] 次失败才下线，中间态保持前一次结论。
 */
internal class PeerPresenceTracker(
    private val successThreshold: Int = SUCCESS_THRESHOLD,
    private val failureThreshold: Int = FAILURE_THRESHOLD,
) {
    var isOnline: Boolean = false
        private set

    private var consecutiveSuccesses: Int = 0
    private var consecutiveFailures: Int = 0

    /** 返回在线状态是否发生变化。 */
    fun onProbe(alive: Boolean): Boolean {
        val before = isOnline
        if (alive) {
            consecutiveFailures = 0
            consecutiveSuccesses++
            if (consecutiveSuccesses >= successThreshold) {
                isOnline = true
            }
        } else {
            consecutiveSuccesses = 0
            consecutiveFailures++
            if (consecutiveFailures >= failureThreshold) {
                isOnline = false
            }
        }
        return before != isOnline
    }

    fun reset() {
        isOnline = false
        consecutiveSuccesses = 0
        consecutiveFailures = 0
    }

    companion object {
        const val SUCCESS_THRESHOLD = 2
        const val FAILURE_THRESHOLD = 3
    }
}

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
    private val presence = PeerPresenceTracker()

    fun start() {
        if (running) return
        running = true
        scope.launch {
            while (isActive && running) {
                val alive = runCatching { heartbeat() }.getOrDefault(false)
                val now = System.currentTimeMillis()
                val changed = presence.onProbe(alive)
                if (changed) {
                    Log.i(TAG, "peer presence changed: ${if (presence.isOnline) "online" else "offline"}")
                }
                val (primaryTimeout, secondaryTimeout) = timeoutSec()
                val myTimeout = when (role()) {
                    SyncRole.PRIMARY -> primaryTimeout
                    SyncRole.SECONDARY -> secondaryTimeout
                    SyncRole.AUTO -> secondaryTimeout // 自动模式取较长者，更保守
                }
                // peerAlive 只由去抖后的心跳状态决定；discovery / 对账结果不再覆盖它。
                _state.value = _state.value.copy(
                    peerAlive = presence.isOnline,
                    lastHeartbeatAt = now,
                    status = if (presence.isOnline) "healthy" else "peer_unreachable",
                )

                if (!presence.isOnline) {
                    // 去抖后才开始累计接管计时：单次超时既不会把 UI 打成不可达，
                    // 也不会触发 epoch +1，避免同步期间网络抖动造成双主切换。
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
        presence.reset()
        _state.value = _state.value.copy(peerAlive = false, status = "idle")
    }

    fun markActive(epoch: Int) {
        _state.value = _state.value.copy(isActive = true, epoch = epoch, status = "active")
    }

    companion object {
        private const val HEARTBEAT_INTERVAL_SEC = 2
    }
}
