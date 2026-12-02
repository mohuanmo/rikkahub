package me.rerere.rikkahub.data.db.migrations

import android.util.Log
import androidx.room.migration.Migration
import androidx.sqlite.db.SupportSQLiteDatabase

private const val TAG = "Migration_35_36"

/**
 * 35 -> 36：为双设备分支/标题 LWW 增加版本戳列。
 *
 * 只 ALTER TABLE 增加带默认值的列，不改动已有数据语义：
 * - conversationentity.title_at / title_device
 * - message_node.select_at / select_device
 */
val Migration_35_36 = object : Migration(35, 36) {
    override fun migrate(db: SupportSQLiteDatabase) {
        Log.i(TAG, "migrate: 35 -> 36 (title/branch LWW stamps)")
        db.execSQL("ALTER TABLE `conversationentity` ADD COLUMN `title_at` INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE `conversationentity` ADD COLUMN `title_device` TEXT NOT NULL DEFAULT ''")
        db.execSQL("ALTER TABLE `message_node` ADD COLUMN `select_at` INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE `message_node` ADD COLUMN `select_device` TEXT NOT NULL DEFAULT ''")
        Log.i(TAG, "migrate: 35 -> 36 success")
    }
}
