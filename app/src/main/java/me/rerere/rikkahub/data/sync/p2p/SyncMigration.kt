package me.rerere.rikkahub.data.sync.p2p

import android.content.Context
import me.rerere.rikkahub.data.model.Conversation
import me.rerere.rikkahub.data.model.MessageNode
import java.time.Instant

/**
 * SCU-Sync 本地数据迁移记录。
 *
 * 迁移规则（严格按用户确认口径）：
 * - 完成凭证：`!running && completedVersion == 当前CANON_VERSION && completedAt > 0`；
 * - 只有满足该凭证才视为「上一次已完整迁移」，此后每次启动仅做轻量标记检查、不再扫描/写库；
 * - 崩溃中断（running=true）或存在未成功条目（completedVersion 未写入）均视为未完成，
 *   下次启动继续补迁；
 * - 补迁基于幂等的 `normalizeConversation`（只有 changed 的会话才写库），因此已迁好的
 *   会话在中断续迁时不会被重复改写，只有未完成的继续处理；
 * - 未来 CANON_VERSION 再次变化时才允许按新版本再做一次迁移。
 */
data class MigrationRecord(
    val attemptVersion: String,
    val completedVersion: String,
    val running: Boolean,
    val attemptAt: Long,
    val completedAt: Long,
    val normalizedCount: Int,
    val lastError: String,
)

/** 旧版对端升级同步的基线指纹对：避免跨算法比对导致每轮都全量搬运 */
data class LegacySyncPair(
    val remoteLegacyFp: String,
    val localLegacyFp: String,
)

interface LocalMigrationStore {
    fun readLocalMigration(): MigrationRecord?
    fun writeLocalMigration(record: MigrationRecord)
    fun getLegacySyncPair(conversationId: String): LegacySyncPair?
    fun putLegacySyncPair(conversationId: String, pair: LegacySyncPair)
}

/** 基于独立 SharedPreferences 的持久化实现（不进 Settings、不随备份覆盖） */
class SharedPrefsLocalMigrationStore(context: Context) : LocalMigrationStore {
    private val prefs = context.applicationContext
        .getSharedPreferences("rikkahub_sync_migration", Context.MODE_PRIVATE)

    override fun readLocalMigration(): MigrationRecord? {
        if (!prefs.contains(KEY_ATTEMPT_VERSION)) return null
        return MigrationRecord(
            attemptVersion = prefs.getString(KEY_ATTEMPT_VERSION, "").orEmpty(),
            completedVersion = prefs.getString(KEY_COMPLETED_VERSION, "").orEmpty(),
            running = prefs.getBoolean(KEY_RUNNING, false),
            attemptAt = prefs.getLong(KEY_ATTEMPT_AT, 0L),
            completedAt = prefs.getLong(KEY_COMPLETED_AT, 0L),
            normalizedCount = prefs.getInt(KEY_NORMALIZED_COUNT, 0),
            lastError = prefs.getString(KEY_LAST_ERROR, "").orEmpty(),
        )
    }

    override fun writeLocalMigration(record: MigrationRecord) {
        prefs.edit()
            .putString(KEY_ATTEMPT_VERSION, record.attemptVersion)
            .putString(KEY_COMPLETED_VERSION, record.completedVersion)
            .putBoolean(KEY_RUNNING, record.running)
            .putLong(KEY_ATTEMPT_AT, record.attemptAt)
            .putLong(KEY_COMPLETED_AT, record.completedAt)
            .putInt(KEY_NORMALIZED_COUNT, record.normalizedCount)
            .putString(KEY_LAST_ERROR, record.lastError)
            .commit() // 同步落盘，保证后续异常退出时标记已在
    }

    override fun getLegacySyncPair(conversationId: String): LegacySyncPair? {
        val r = prefs.getString("legacy_r_${conversationId}_fp", null) ?: return null
        val l = prefs.getString("legacy_l_${conversationId}_fp", null) ?: return null
        return LegacySyncPair(r, l)
    }

    override fun putLegacySyncPair(conversationId: String, pair: LegacySyncPair) {
        prefs.edit()
            .putString("legacy_r_${conversationId}_fp", pair.remoteLegacyFp)
            .putString("legacy_l_${conversationId}_fp", pair.localLegacyFp)
            .apply()
    }

    private companion object {
        const val KEY_ATTEMPT_VERSION = "scu_attempt_version"
        const val KEY_COMPLETED_VERSION = "scu_completed_version"
        const val KEY_RUNNING = "scu_running"
        const val KEY_ATTEMPT_AT = "scu_attempt_at"
        const val KEY_COMPLETED_AT = "scu_completed_at"
        const val KEY_NORMALIZED_COUNT = "scu_normalized_count"
        const val KEY_LAST_ERROR = "scu_last_error"
    }
}

class InMemoryLocalMigrationStore : LocalMigrationStore {
    @Volatile var record: MigrationRecord? = null
    private val legacy = mutableMapOf<String, LegacySyncPair>()
    override fun readLocalMigration(): MigrationRecord? = record
    override fun writeLocalMigration(record: MigrationRecord) { this.record = record }
    override fun getLegacySyncPair(conversationId: String): LegacySyncPair? = legacy[conversationId]
    override fun putLegacySyncPair(conversationId: String, pair: LegacySyncPair) { legacy[conversationId] = pair }
}

/** 纯函数策略：不依赖 Android，便于静态与动态模拟测试 */
object SyncMigrationPolicy {
    val TARGET_VERSION: String get() = SemanticCanonical.CANON_VERSION

    /** 上一次是否已「完整」完成当前算法版本的迁移 */
    fun isLastMigrationComplete(record: MigrationRecord?, target: String = TARGET_VERSION): Boolean =
        record != null && !record.running && record.completedVersion == target && record.completedAt > 0L

    /** 未完整完成（首次/中断/失败）都需要继续补迁 */
    fun shouldRunLocalMigration(record: MigrationRecord?): Boolean = !isLastMigrationComplete(record)

    /**
     * 无损规范化单个会话：节点排序、节点内消息按 (createdAt, id) 规范化、selectIndex 归界。
     * 不改 UUID、不改写正文/时间戳、不把图片 URL 转码成 data: 落库（避免数据库膨胀和画质损失）。
     */
    fun normalizeConversation(conv: Conversation): Pair<Conversation, Boolean> {
        val normalizedNodes = ConversationMergeEngine.sortedNodes(conv.messageNodes).map { node ->
            val sortedMessages = node.messages.sortedWith(
                compareBy<me.rerere.ai.ui.UIMessage> { it.createdAt }.thenBy { it.id.toString() }
            )
            val safeIndex = node.selectIndex.coerceIn(0, (sortedMessages.size - 1).coerceAtLeast(0))
            if (sortedMessages == node.messages && safeIndex == node.selectIndex) node
            else node.copy(messages = sortedMessages, selectIndex = safeIndex)
        }
        val changed = normalizedNodes != conv.messageNodes
        return (if (changed) conv.copy(messageNodes = normalizedNodes) else conv) to changed
    }
}
