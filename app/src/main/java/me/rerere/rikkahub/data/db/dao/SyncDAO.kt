package me.rerere.rikkahub.data.db.dao

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import androidx.room.Transaction
import androidx.room.Upsert
import me.rerere.rikkahub.data.db.entity.SyncCursorEntity
import me.rerere.rikkahub.data.db.entity.SyncEventEntity

/**
 * 同步日志与 ACK 游标的 DAO。
 *
 * 写日志用 IGNORE 实现幂等：相同 (epoch, seq, session_id) 的块只落一次。
 */
@Dao
interface SyncDAO {
    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun insertEvent(event: SyncEventEntity): Long

    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun insertEvents(events: List<SyncEventEntity>)

    /**
     * 按 epoch 与游标补差，只取 seq > afterSeq 的连续事件，按 seq 升序。
     */
    @Query(
        """
        SELECT * FROM sync_event
        WHERE epoch = :epoch AND seq > :afterSeq
        ORDER BY seq ASC
        LIMIT :limit
        """
    )
    suspend fun queryAfter(epoch: Int, afterSeq: Long, limit: Int = 500): List<SyncEventEntity>

    /**
     * 全表最大 seq：seq 跨 epoch 全局单调。
     * 故障接管切 epoch 后，对端已有的 ACK 游标和 seq 去重仍然有效。
     */
    @Query("SELECT COALESCE(MAX(seq), 0) FROM sync_event")
    suspend fun maxSeq(): Long

    @Query("SELECT COALESCE(MAX(epoch), 0) FROM sync_event")
    suspend fun maxEpoch(): Int

    @Upsert
    suspend fun upsertCursor(cursor: SyncCursorEntity)

    @Query("SELECT * FROM sync_cursor WHERE peer_id = :peerId AND epoch = :epoch")
    suspend fun getCursor(peerId: String, epoch: Int): SyncCursorEntity?

    @Query("SELECT * FROM sync_cursor WHERE peer_id = :peerId")
    suspend fun getCursors(peerId: String): List<SyncCursorEntity>

    /**
     * 仍在进行、尚未收到 finished/failed 的会话，用于接管后续写。
     */
    @Query(
        """
        SELECT session_id FROM sync_event
        WHERE kind = 'status' AND payload = 'started'
          AND session_id NOT IN (
            SELECT session_id FROM sync_event
            WHERE kind = 'status'
              AND (payload LIKE 'finished%' OR payload LIKE 'failed%' OR payload LIKE 'resume%')
          )
        GROUP BY session_id
        """
    )
    suspend fun unfinishedSessions(): List<String>

    @Query("DELETE FROM sync_event WHERE ts < :before")
    suspend fun purgeBefore(before: Long): Int

    @Transaction
    suspend fun appendWithSeq(
        sessionId: String,
        kind: String,
        payload: String,
        device: String,
        path: String = "",
        sandbox: Boolean = false,
    ): SyncEventEntity {
        val epoch = maxEpoch()
        val seq = maxSeq() + 1
        val event = SyncEventEntity(
            epoch = epoch,
            seq = seq,
            sessionId = sessionId,
            kind = kind,
            payload = payload,
            device = device,
            path = path,
            sandbox = sandbox,
        )
        insertEvent(event)
        return event
    }
}
