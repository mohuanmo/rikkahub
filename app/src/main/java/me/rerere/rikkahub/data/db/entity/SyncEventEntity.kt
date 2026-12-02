package me.rerere.rikkahub.data.db.entity

import androidx.room.ColumnInfo
import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey

/**
 * 双设备同步的追加日志（真相源）。
 *
 * 每个流式块 / 状态变更都作为一条不可变事件落库，用 (epoch, seq, session_id) 唯一定位。
 * 对端通过 (epoch, seq) ACK 游标补差，实现幂等重放。epoch 在接管时 +1，
 * 各 epoch 的 seq 独立递增，避免切换 epoch 后游标卡死。
 *
 * 沙箱路径由 [sandbox] 标记，配合 SandboxGuard 在推送时二次校验，默认禁止同步。
 */
@Entity(
    tableName = "sync_event",
    indices = [
        Index(value = ["epoch", "seq", "session_id"], unique = true),
        Index(value = ["ts"]),
    ],
)
data class SyncEventEntity(
    @PrimaryKey(autoGenerate = true)
    @ColumnInfo("id")
    val id: Long = 0,
    @ColumnInfo("epoch")
    val epoch: Int,
    @ColumnInfo("seq")
    val seq: Long,
    @ColumnInfo("session_id")
    val sessionId: String,
    @ColumnInfo("kind")
    val kind: String,
    @ColumnInfo("payload")
    val payload: String,
    @ColumnInfo("device")
    val device: String,
    @ColumnInfo("path", defaultValue = "")
    val path: String = "",
    @ColumnInfo("sandbox", defaultValue = "0")
    val sandbox: Boolean = false,
    @ColumnInfo("ts")
    val ts: Long = System.currentTimeMillis(),
)
