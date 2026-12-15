package me.rerere.rikkahub.data.db.migrations

import android.util.Log
import androidx.room.migration.Migration
import androidx.sqlite.db.SupportSQLiteDatabase
import me.rerere.ai.ui.UIMessage
import me.rerere.rikkahub.data.db.DatabaseMigrationTracker
import me.rerere.rikkahub.data.model.conversationPreview
import me.rerere.rikkahub.utils.JsonInstant
import me.rerere.rikkahub.utils.replaceLoneSurrogates
import me.rerere.rikkahub.utils.splitSqliteMergedSurrogates

private const val TAG = "Migration_36_37"

// 往前最多看几个节点找有文字的消息；再往前还找不到就留空，下次保存会话时会重新计算
private const val LOOKBACK_NODES = 8

/**
 * 36 -> 37：合并上游会话预览列与双设备同步表。
 *
 * - 上游 3.4.0 在 34 -> 35 增加了 ConversationEntity.preview；
 * - 本定制分支在 34 -> 35 / 35 -> 36 增加了同步表与 LWW 版本戳；
 * - 两条 migration 链合并后统一提升到 37：
 *   - 已有同步表存在时创建语句使用 IF NOT EXISTS，不会重复建表；
 *   - preview 列不存在时才添加并回填，兼容从定制版 36 升级的用户；
 *   - 从上游 35 升级的用户已有 preview，本迁移只补同步表。
 */
val Migration_36_37 = object : Migration(36, 37) {
    override fun migrate(db: SupportSQLiteDatabase) {
        Log.i(TAG, "migrate: start migrate from 36 to 37 (sync tables + preview)")
        DatabaseMigrationTracker.onMigrationStart(36, 37)
        try {
            createSyncTables(db)
            if (!hasColumn(db, "ConversationEntity", "preview")) {
                db.execSQL("ALTER TABLE `ConversationEntity` ADD COLUMN `preview` TEXT NOT NULL DEFAULT ''")
                fillPreviews(db)
            }
            Log.i(TAG, "migrate: migrate from 36 to 37 success")
        } finally {
            DatabaseMigrationTracker.onMigrationEnd()
        }
    }

    private fun createSyncTables(db: SupportSQLiteDatabase) {
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS `sync_event` (
                `id` INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                `epoch` INTEGER NOT NULL,
                `seq` INTEGER NOT NULL,
                `session_id` TEXT NOT NULL,
                `kind` TEXT NOT NULL,
                `payload` TEXT NOT NULL,
                `device` TEXT NOT NULL,
                `path` TEXT NOT NULL DEFAULT '',
                `sandbox` INTEGER NOT NULL DEFAULT 0,
                `ts` INTEGER NOT NULL
            )
            """.trimIndent()
        )
        db.execSQL(
            "CREATE UNIQUE INDEX IF NOT EXISTS `index_sync_event_epoch_seq_session_id` " +
                "ON `sync_event` (`epoch`, `seq`, `session_id`)"
        )
        db.execSQL(
            "CREATE INDEX IF NOT EXISTS `index_sync_event_ts` ON `sync_event` (`ts`)"
        )
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS `sync_cursor` (
                `peer_id` TEXT NOT NULL,
                `epoch` INTEGER NOT NULL,
                `acked_seq` INTEGER NOT NULL,
                PRIMARY KEY (`peer_id`, `epoch`)
            )
            """.trimIndent()
        )
    }

    private fun hasColumn(db: SupportSQLiteDatabase, table: String, column: String): Boolean {
        db.query("PRAGMA table_info(`$table`)").use { cursor ->
            val nameIndex = cursor.getColumnIndex("name")
            if (nameIndex < 0) return false
            while (cursor.moveToNext()) {
                if (cursor.getString(nameIndex).equals(column, ignoreCase = true)) return true
            }
        }
        return false
    }

    private fun fillPreviews(db: SupportSQLiteDatabase) {
        val ids = db.query("SELECT id FROM ConversationEntity").use { cursor ->
            buildList { while (cursor.moveToNext()) add(cursor.getString(0)) }
        }
        var filled = 0
        ids.forEach { id ->
            val preview = runCatching { previewOf(db, id) }
                .onFailure { Log.w(TAG, "migrate: skip conversation $id", it) }
                .getOrNull()
                .orEmpty()
            if (preview.isNotEmpty()) {
                db.execSQL("UPDATE ConversationEntity SET preview = ? WHERE id = ?", arrayOf(preview, id))
                filled++
            }
        }
        Log.i(TAG, "migrate: filled $filled/${ids.size} previews")
    }

    private fun previewOf(db: SupportSQLiteDatabase, conversationId: String): String {
        val messages = db.query(
            "SELECT messages, select_index FROM message_node WHERE conversation_id = ? " +
                "ORDER BY node_index DESC LIMIT $LOOKBACK_NODES",
            arrayOf(conversationId),
        ).use { cursor ->
            buildList {
                while (cursor.moveToNext()) {
                    decodeMessages(cursor.getString(0))?.getOrNull(cursor.getInt(1))?.let(::add)
                }
            }
        }
        return conversationPreview(messages.asSequence()).replaceLoneSurrogates()
    }

    private fun decodeMessages(json: String): List<UIMessage>? =
        runCatching { JsonInstant.decodeFromString<List<UIMessage>>(json) }.getOrNull()
            ?: runCatching { JsonInstant.decodeFromString<List<UIMessage>>(json.splitSqliteMergedSurrogates()) }
                .getOrNull()
}
