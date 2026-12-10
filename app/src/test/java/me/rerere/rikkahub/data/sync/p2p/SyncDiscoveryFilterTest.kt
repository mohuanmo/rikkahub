package me.rerere.rikkahub.data.sync.p2p

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * 发现机制稳定性回归测试。
 *
 * 复现两个真实问题：
 *  1. 扫描到自己 → 显示"对端不可达"：自设备必须被过滤，不能进 peer 池。
 *  2. 晚加入发现不了：serviceAdded 阶段 TXT 还没到，空 deviceId 的中间态不能入池，
 *     必须等 serviceResolved / 主动枚举拿到完整 id —— 否则永远匹配不上配对 id。
 */
class SyncDiscoveryFilterTest {
    private val self = "DEVICE-SELF-1111"

    @Test
    fun `自身设备必须被过滤不能进入peer池`() {
        assertFalse(
            "自己的 mDNS 服务不能被当成对端，否则会显示发现设备但对端不可达",
            shouldAcceptDiscoveredPeer(deviceId = self, hasAddress = true, selfId = self),
        )
    }

    @Test
    fun `serviceAdded阶段的空deviceId不能入池`() {
        assertFalse(
            "TXT 未解析完的空 id 入池后永远匹配不上配对 id，必须等 serviceResolved",
            shouldAcceptDiscoveredPeer(deviceId = "", hasAddress = true, selfId = self),
        )
    }

    @Test
    fun `无地址的服务不能入池`() {
        assertFalse(
            "没有 inetAddress 无法连接，不能入池",
            shouldAcceptDiscoveredPeer(deviceId = "DEVICE-PEER-2222", hasAddress = false, selfId = self),
        )
    }

    @Test
    fun `真正的对端完整信息必须被接受`() {
        assertTrue(
            "有完整 deviceId + 地址且非自身的对端必须入池",
            shouldAcceptDiscoveredPeer(deviceId = "DEVICE-PEER-2222", hasAddress = true, selfId = self),
        )
    }

    @Test
    fun `deviceId大小写不同视为不同设备（稳定id精确匹配）`() {
        assertTrue(
            "deviceId 是精确字符串，不能因大小写近似就把对端当自己过滤掉",
            shouldAcceptDiscoveredPeer(deviceId = self.lowercase(), hasAddress = true, selfId = self),
        )
    }
}
