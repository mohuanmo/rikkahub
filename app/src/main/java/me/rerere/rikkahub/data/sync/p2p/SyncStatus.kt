package me.rerere.rikkahub.data.sync.p2p

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update

/**
 * 双设备同步的可观测状态。设置页连接状态卡片读取这里。
 *
 * 数据来源：SyncDiscovery.peers（mDNS 发现）、FailoverController.state（心跳/epoch）、
 * SyncClient 的摘要对账与合并统计、SyncPairingStore（配对状态）。
 */
class SyncStatus {
    data class Peer(
        val name: String,
        val deviceId: String,
        val address: String,
        val port: Int,
        val lastSeen: Long = System.currentTimeMillis(),
    )

    /** 单条对话的差异分类（§5.2 阶段二） */
    enum class DiffKind {
        MISSING_ON_PEER,
        MISSING_ON_SELF,
        CONTENT_DIFF,
        META_DIFF,
        SELECTION_DIFF,
        IN_SYNC,
    }

    /** 一次对账的阶段；设置页据此显示真实进度，而不是只显示一个布尔值 */
    enum class SyncPhase { IDLE, SUMMARY, DIFF, PULL, PUSH, VERIFY, DONE, ERROR }

    data class SyncProgress(
        val phase: SyncPhase = SyncPhase.IDLE,
        val completed: Int = 0,
        val total: Int = 0,
        val detail: String = "",
        /** 整轮同步的累计百分比（0-100），UI 直接显示它，不再显示三段计数。 */
        val percent: Int = 0,
        /** 细阶段标签（摘要/比对/拉取/推送/校验/退避定位…），用于更细的进度呈现 */
        val stage: String = "",
        /** 当前正在处理的对话标题（并发时显示进度最快的那个） */
        val currentItem: String = "",
        /** 当前并发 worker 数，便于 UI 显示"多路并行" */
        val activeWorkers: Int = 0,
    )

    data class ConversationDiff(
        val conversationId: String,
        val title: String,
        val kind: DiffKind,
        val updateAt: Long,
        val nodeCount: Int,
        val totalBytes: Long,
    )

    /** 对端删除标记：只提示，由用户决定是否同步删除 */
    data class DeletedNotice(
        val conversationId: String,
        val title: String,
        val deletedAt: Long,
        val fromDevice: String,
    )

    /**
     * 单对话「主动刷新」进度：用户在对话页点刷新时驱动顶栏进度。
     * 阶段用简短文案，UI 只显示一行「同步消息 45%」。
     */
    data class ConversationRefresh(
        val conversationId: String = "",
        val active: Boolean = false,
        val percent: Int = 0,
        val stage: String = "",
        val success: Boolean = false,
    )

    data class Stats(
        val conversationsMerged: Long = 0,
        val chunksTransferred: Long = 0,
        val streamEventsPushed: Long = 0,
        val streamEventsApplied: Long = 0,
        val auxItemsApplied: Long = 0,
        val lastSyncAt: Long = 0L,
        val lastError: String = "",
    )

    data class State(
        val enabled: Boolean = false,
        val discoveryStarted: Boolean = false,
        val selfName: String = "",
        val selfId: String = "",
        val selfPort: Int = 0,
        val peers: List<Peer> = emptyList(),
        val peerAlive: Boolean = false,
        val epoch: Int = 0,
        val isActive: Boolean = false,
        val heartbeatStatus: String = "idle",
        val syncing: Boolean = false,
        val progress: SyncProgress = SyncProgress(),
        val conversationRefresh: ConversationRefresh = ConversationRefresh(),
        val diffs: List<ConversationDiff> = emptyList(),
        val pendingDeletes: List<DeletedNotice> = emptyList(),
        val stats: Stats = Stats(),
        // 配对状态：null=未知，false=未配对，true=已配对
        val paired: Boolean? = null,
        val pairedPeerName: String = "",
        val pairedPeerId: String = "",
    )

    private val _state = MutableStateFlow(State())
    val state: StateFlow<State> = _state.asStateFlow()

    fun update(transform: (State) -> State) {
        // 并发拉取/推送 + 心跳线程都会写状态；必须用 StateFlow 的原子 update，
        // 否则两个线程同时读旧值再写回会互相覆盖（进度倒退、心跳丢失）。
        _state.update { transform(it) }
    }

    fun addDeleteNotice(notice: DeletedNotice) {
        _state.update { s ->
            s.copy(pendingDeletes = (s.pendingDeletes + notice).distinctBy { it.conversationId })
        }
    }

    fun removeDeleteNotice(conversationId: String) {
        _state.update { s ->
            s.copy(pendingDeletes = s.pendingDeletes.filterNot { it.conversationId == conversationId })
        }
    }
}

/**
 * 把阶段进度折算成整轮百分比。
 *
 * 权重：摘要 0-5%，差异 5-10%，拉取 10-50%，推送 50-85%，校验 85-99%，完成 100%。
 * 单调递增：并发拉取/推送多个对话时，慢任务完成的 detail 可能交错，但百分比绝不倒退。
 */
internal fun syncProgressPercent(
    phase: SyncStatus.SyncPhase,
    completed: Int,
    total: Int,
    previous: Int,
): Int {
    val fraction = if (total > 0) (completed.toFloat() / total).coerceIn(0f, 1f) else 0f
    val raw = when (phase) {
        SyncStatus.SyncPhase.IDLE -> 0
        SyncStatus.SyncPhase.SUMMARY -> 5
        SyncStatus.SyncPhase.DIFF -> 10
        SyncStatus.SyncPhase.PULL -> (10 + fraction * 40).toInt()
        SyncStatus.SyncPhase.PUSH -> (50 + fraction * 35).toInt()
        SyncStatus.SyncPhase.VERIFY -> (85 + fraction * 14).toInt()
        SyncStatus.SyncPhase.DONE -> 100
        SyncStatus.SyncPhase.ERROR -> previous
    }
    return when (phase) {
        SyncStatus.SyncPhase.IDLE -> 0
        SyncStatus.SyncPhase.DONE -> 100
        else -> maxOf(raw, previous.coerceIn(0, 100))
    }
}
