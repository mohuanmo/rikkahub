package me.rerere.rikkahub.data.sync.p2p

import android.content.Context

/**
 * 配置字段组级 LWW 时钟。
 *
 * 设计约束：
 * - 独立 SharedPreferences，不写进 Settings，因此不会被原版备份 ZIP 导出/覆盖；
 * - 每个字段组记录 (指纹, 逻辑时间戳, 最后修改设备) 三元组；
 * - "最后改动为准"用 (ts, deviceId) 字典序比较，ts 相同时用 deviceId 做确定性裁决；
 * - 逻辑时间戳单调推进（至少 prev+1），避免同一毫秒内连续改动或跨设备时钟回拨导致丢更新。
 */
class SyncConfigClock(context: Context) {
    private val prefs = context.applicationContext.getSharedPreferences(
        "rikkahub_sync_config_clock", Context.MODE_PRIVATE
    )

    data class Stamp(val fingerprint: String, val ts: Long, val deviceId: String)

    fun get(field: String): Stamp = Stamp(
        fingerprint = prefs.getString("${field}_fp", "").orEmpty(),
        ts = prefs.getLong("${field}_ts", 0L),
        deviceId = prefs.getString("${field}_dev", "").orEmpty(),
    )

    /**
     * 观察本地当前值：指纹与记录不同即视为本地改动，推进逻辑时间戳。
     * 指纹一致则原样返回，保证同一份值在对账往返中时间戳不被反复刷新。
     */
    fun observeLocal(field: String, fingerprint: String, deviceId: String): Stamp {
        val prev = get(field)
        if (prev.fingerprint == fingerprint && fingerprint.isNotEmpty()) return prev
        val next = Stamp(
            fingerprint = fingerprint,
            ts = maxOf(System.currentTimeMillis(), prev.ts + 1),
            deviceId = deviceId,
        )
        write(field, next)
        return next
    }

    /** 接受远端值后对齐本地时钟，避免下一次 configEnvelope 把远端值误判为本地新改动。 */
    fun acceptRemote(field: String, fingerprint: String, ts: Long, deviceId: String) {
        write(field, Stamp(fingerprint, ts, deviceId))
    }

    /** LWW 裁决：先比 ts，相等再比 deviceId，保证两端结论一致。 */
    fun isNewer(candidateTs: Long, candidateDeviceId: String, current: Stamp): Boolean {
        if (candidateTs != current.ts) return candidateTs > current.ts
        return candidateDeviceId > current.deviceId
    }

    private fun write(field: String, stamp: Stamp) {
        prefs.edit()
            .putString("${field}_fp", stamp.fingerprint)
            .putLong("${field}_ts", stamp.ts)
            .putString("${field}_dev", stamp.deviceId)
            .apply()
    }
}
