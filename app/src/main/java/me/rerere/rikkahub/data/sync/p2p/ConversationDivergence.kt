package me.rerere.rikkahub.data.sync.p2p

/**
 * 对话级「退避式折半定位」差异算法（用户主动刷新功能的核心）。
 *
 * 用户在对话页点刷新时，两端各自计算当前对话的消息指纹序列，然后：
 * 1. [stableTail] 排除尾部不稳定消息——正在生成中的助手回复、以及最后一条用户消息
 *    （正文与图片是分两条事件补发的，刚发出时两端内容不同是暂时的）。不排除的话，
 *    每次比对都会因为这块「活动区」被判为差异，永远清不掉。
 * 2. [firstDivergence] 用折半（二分最长公共前缀）定位第一处分歧，不再逐条线性扫描；
 *    n 条消息只需 log2(n) 次前缀比较，几十条消息几次就能定位。
 * 3. 从分歧点起算出需要拉取（对端有）和需要推送（本地有）的消息 id，做增量补发。
 * 4. 补发后两端再算一次，[Divergence.inSync] 为真即确认一致、进度推到 100%。
 *
 * 纯函数，无 IO、无 Android 依赖，便于单测。
 */

/** 一条消息的稳定指纹：全局身份 id + 语义正文指纹 */
data class MsgFp(val id: String, val fp: String)

/**
 * 折半定位结果。
 * - [inSync]：两端稳定区完全一致；
 * - [commonPrefix]：最长公共前缀长度（第一处分歧下标）；
 * - [pullIds]：对端有、本地缺或正文不同 → 从对端拉取；
 * - [pushIds]：本地有、对端缺或正文不同 → 推送给对端。
 */
data class Divergence(
    val inSync: Boolean,
    val commonPrefix: Int,
    val pullIds: List<String>,
    val pushIds: List<String>,
) {
    companion object {
        val SYNCED = Divergence(true, -1, emptyList(), emptyList())
    }
}

object ConversationDivergence {
    /**
     * 计算稳定指纹序列：丢弃尾部「活动区」。
     * 从后往前丢掉所有 unfinished 助手消息（正在流式生成），
     * 再丢掉最后一条用户消息（可能正文/图片还没补齐）。
     *
     * 用泛型 + 谓词，避免依赖 UIMessage，方便单测。
     */
    fun <T> stableTail(
        messages: List<T>,
        isUnfinishedAssistant: (T) -> Boolean,
        isUser: (T) -> Boolean,
    ): List<T> {
        if (messages.isEmpty()) return emptyList()
        var end = messages.size
        while (end > 0 && isUnfinishedAssistant(messages[end - 1])) end--
        if (end > 0 && isUser(messages[end - 1])) end--
        return if (end == messages.size) messages.toList() else messages.subList(0, end)
    }

    /**
     * 折半定位第一处分歧：二分最长公共前缀 k，使前 k 条 (id, fp) 完全相同。
     * 前缀之后的两端消息做差集 → 待拉取 / 待推送 id。
     */
    fun firstDivergence(local: List<MsgFp>, remote: List<MsgFp>): Divergence {
        val n = minOf(local.size, remote.size)
        var lo = 0
        var hi = n
        while (lo < hi) {
            val mid = (lo + hi + 1) / 2
            if (prefixEquals(local, remote, mid)) lo = mid else hi = mid - 1
        }
        val k = lo
        // 完全一致：前缀长度已覆盖两端全部消息
        if (k == local.size && k == remote.size) return Divergence.SYNCED

        val localTail = local.drop(k).associateBy { it.id }
        val remoteTail = remote.drop(k).associateBy { it.id }

        val pull = mutableListOf<String>()
        remoteTail.forEach { (id, rfp) ->
            val lfp = localTail[id]
            if (lfp == null || lfp.fp != rfp.fp) pull += id
        }
        val push = mutableListOf<String>()
        localTail.forEach { (id, lfp) ->
            val rfp = remoteTail[id]
            if (rfp == null || rfp.fp != lfp.fp) push += id
        }
        return Divergence(false, k, pull, push)
    }

    private fun prefixEquals(a: List<MsgFp>, b: List<MsgFp>, count: Int): Boolean {
        if (count == 0) return true
        if (a.size < count || b.size < count) return false
        for (i in 0 until count) {
            if (a[i].id != b[i].id || a[i].fp != b[i].fp) return false
        }
        return true
    }
}
