package me.rerere.rikkahub.data.db.entity

import androidx.room.ColumnInfo
import androidx.room.Entity

/**
 * 对端 ACK 游标：按 (peer_id, epoch) 分别记录已确认的最大 seq。
 *
 * 不能用一个全局游标：epoch 切换后新 epoch 的 seq 从 1 重新计数，
 * 全局游标会把新 epoch 的块误判为已同步（见坑位 PIT-001）。
 */
@Entity(
    tableName = "sync_cursor",
    primaryKeys = ["peer_id", "epoch"],
)
data class SyncCursorEntity(
    @ColumnInfo("peer_id")
    val peerId: String,
    @ColumnInfo("epoch")
    val epoch: Int,
    @ColumnInfo("acked_seq")
    val ackedSeq: Long,
)
