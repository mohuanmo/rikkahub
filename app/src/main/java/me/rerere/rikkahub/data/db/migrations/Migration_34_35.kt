package me.rerere.rikkahub.data.db.migrations

import android.util.Log
import androidx.room.migration.Migration
import androidx.sqlite.db.SupportSQLiteDatabase

private const val TAG = "Migration_34_35"

/**
 * 34 -> 35：新增双设备同步日志表与 ACK 游标表。
 *
 * 只建新表与索引，不改动任何已有表的字段，保证原版官方备份 ZIP 恢复后
 * Room migration 链照常工作（原版备份不含新表，迁移时从空表开始）。
 */
val Migration_34_35 = object : Migration(34, 35) {
    override fun migrate(db: SupportSQLiteDatabase) {
        Log.i(TAG, "migrate: 34 -> 35 (sync tables)")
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
        Log.i(TAG, "migrate: 34 -> 35 success")
    }
}
