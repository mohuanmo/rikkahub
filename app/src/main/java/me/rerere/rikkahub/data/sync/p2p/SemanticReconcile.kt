package me.rerere.rikkahub.data.sync.p2p

import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode

/**
 * SCU-Sync · L4/L5/L6 层：分支感知差异分类、逐级下钻与收敛凭证。
 *
 * 与旧实现的关键区别：
 * 1. 差异判定只基于 [SemanticCanonical] 的语义哈希，不再直接序列化原始对象；
 * 2. 引入「稳定区根哈希」与「完整根哈希」双层判据，活动区差异不进入「待处理差异」；
 * 3. 正文哈希与分支选择哈希正交，切换分支不会被判成 CONTENT_DIFF；
 * 4. 差异分类与合并裁决同源，保证「合并后重算 ⇒ 两端根哈希相等」。
 */
object SemanticReconcile {

    enum class Kind {
        IN_SYNC,
        /** 仅活动区（未完成的流式助手消息）不同，不算待处理差异 */
        ACTIVE_ONLY,
        MISSING_ON_SELF,
        MISSING_ON_PEER,
        CONTENT_DIFF,
        META_DIFF,
        SELECTION_DIFF,
    }

    data class Verdict(
        val conversationId: String,
        val kind: Kind,
        val stableEqual: Boolean,
        val fullEqual: Boolean,
        /** 正文真正不同的节点（供下钻，只拉这些节点） */
        val divergentNodeIds: List<String> = emptyList(),
        /** 同 id 但语义哈希不同的消息（S2 冲突版本） */
        val divergentMessageIds: List<String> = emptyList(),
        /** 仅 selectIndex 不同的节点 */
        val divergentSelectionNodeIds: List<String> = emptyList(),
    ) {
        /** 是否应在「待处理差异」列表中显示给用户 */
        val isPending: Boolean
            get() = kind != Kind.IN_SYNC && kind != Kind.ACTIVE_ONLY
    }

    /**
     * 本机视角比较同一对话的两个状态。任一为 null 表示对端缺失 / 本机缺失。
     */
    fun diff(
        conversationId: String,
        local: Conversation?,
        remote: Conversation?,
        mediaResolver: MediaTokenResolver? = null,
    ): Verdict {
        if (local == null && remote == null) {
            return Verdict(conversationId, Kind.IN_SYNC, true, true)
        }
        if (local == null) {
            return Verdict(conversationId, Kind.MISSING_ON_SELF, false, false)
        }
        if (remote == null) {
            return Verdict(conversationId, Kind.MISSING_ON_PEER, false, false)
        }

        val stableEqual = SemanticCanonical.stableConversationHash(local, mediaResolver) ==
            SemanticCanonical.stableConversationHash(remote, mediaResolver)
        val fullEqual = SemanticCanonical.conversationHash(local, mediaResolver) ==
            SemanticCanonical.conversationHash(remote, mediaResolver)
        if (stableEqual && fullEqual) {
            return Verdict(conversationId, Kind.IN_SYNC, true, true)
        }

        val metaEqual = SemanticCanonical.metadataHash(local) == SemanticCanonical.metadataHash(remote)
        val lNodes = local.messageNodes.associateBy { it.id.toString() }
        val rNodes = remote.messageNodes.associateBy { it.id.toString() }

        val divergentNodes = mutableListOf<String>()
        val divergentMessages = mutableListOf<String>()
        val divergentSelections = mutableListOf<String>()

        (lNodes.keys + rNodes.keys).sorted().forEach { nodeId ->
            val ln = lNodes[nodeId]
            val rn = rNodes[nodeId]
            when {
                ln == null || rn == null -> {
                    // 一侧缺失整条分支：由上层按节点并集补齐，不误判为正文冲突
                    divergentNodes += nodeId
                }
                else -> {
                    if (SemanticCanonical.nodeContentHash(ln, mediaResolver) != SemanticCanonical.nodeContentHash(rn, mediaResolver)) {
                        divergentNodes += nodeId
                        val lm = ln.messages.associateBy { it.id.toString() }
                        val rm = rn.messages.associateBy { it.id.toString() }
                        (lm.keys + rm.keys).sorted().forEach { msgId ->
                            val a = lm[msgId]
                            val b = rm[msgId]
                            if (a != null && b != null) {
                                val verdict = SemanticCanonical.classifyIdentity(
                                    localId = msgId,
                                    localHash = SemanticCanonical.messageHash(a, mediaResolver),
                                    remoteId = msgId,
                                    remoteHash = SemanticCanonical.messageHash(b, mediaResolver),
                                )
                                // S1 单一内容、S4 不同单元（并集保留）都不算冲突版本
                                if (verdict == SemanticCanonical.IdentityVerdict.SAME_IDENTITY_DIVERGENT) {
                                    divergentMessages += msgId
                                }
                            }
                        }
                    }
                    if (SemanticCanonical.nodeSelectionHash(ln) != SemanticCanonical.nodeSelectionHash(rn)) {
                        divergentSelections += nodeId
                    }
                }
            }
        }

        val kind = when {
            stableEqual && !fullEqual -> Kind.ACTIVE_ONLY
            divergentNodes.isNotEmpty() -> Kind.CONTENT_DIFF
            !metaEqual -> Kind.META_DIFF
            divergentSelections.isNotEmpty() -> Kind.SELECTION_DIFF
            else -> Kind.ACTIVE_ONLY
        }
        return Verdict(
            conversationId = conversationId,
            kind = kind,
            stableEqual = stableEqual,
            fullEqual = fullEqual,
            divergentNodeIds = divergentNodes,
            divergentMessageIds = divergentMessages,
            divergentSelectionNodeIds = divergentSelections,
        )
    }

    /** 收敛凭证：两端完整根哈希相等即已收敛（可用于同步末尾二次确认） */
    fun isConverged(local: Conversation, remote: Conversation, mediaResolver: MediaTokenResolver? = null): Boolean =
        SemanticCanonical.conversationHash(local, mediaResolver) ==
            SemanticCanonical.conversationHash(remote, mediaResolver)

    /** 稳定区是否已一致（用户视角「待处理差异」是否为零） */
    fun isStableSynced(local: Conversation, remote: Conversation, mediaResolver: MediaTokenResolver? = null): Boolean =
        SemanticCanonical.stableConversationHash(local, mediaResolver) ==
            SemanticCanonical.stableConversationHash(remote, mediaResolver)

    /** 供 UI 差异计数使用：活动区差异不计入「待处理差异」 */
    fun pendingCount(verdicts: List<Verdict>): Int = verdicts.count { it.isPending }

    /** 仅在指定节点范围内是否收敛，用于逐级下钻的终止条件 */
    fun isNodeConverged(
        local: MessageNode?,
        remote: MessageNode?,
        mediaResolver: MediaTokenResolver? = null,
    ): Boolean = when {
        local == null && remote == null -> true
        local == null || remote == null -> false
        else -> SemanticCanonical.nodeContentHash(local, mediaResolver) ==
            SemanticCanonical.nodeContentHash(remote, mediaResolver) &&
            SemanticCanonical.nodeSelectionHash(local) == SemanticCanonical.nodeSelectionHash(remote)
    }
}
