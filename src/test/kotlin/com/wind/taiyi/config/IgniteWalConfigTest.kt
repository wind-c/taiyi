package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import org.apache.ignite.configuration.WALMode
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

/**
 * Ignite WAL 配置测试：验证 WAL 段大小/段数/归档上限等参数可从配置读取并生效。
 *
 * 背景：Ignite 2.x 启动时会预创建 walSegments 个 WAL 段文件，每段固定 walSegmentSize 字节。
 * 默认值 10 x 64MB = 640MB/节点，即使实际数据只有几 MB。调小这两个参数可直接降低磁盘占用。
 */
class IgniteWalConfigTest {

    @Test
    fun `should use Ignite default wal settings when not configured`() {
        val config = DataStorageConfig.fromJson(JsonObject())

        assertEquals(64 * 1024 * 1024, config.walSegmentSize)
        assertEquals(10, config.walSegments)
        assertEquals(WALMode.LOG_ONLY.name, config.walMode)
    }

    @Test
    fun `should parse wal tuning from json`() {
        val config = DataStorageConfig.fromJson(
            JsonObject()
                .put("walSegmentSize", 16 * 1024 * 1024)
                .put("walSegments", 4)
                .put("walMode", "FSYNC")
                .put("maxWalArchiveSize", 128 * 1024 * 1024L)
        )

        assertEquals(16 * 1024 * 1024, config.walSegmentSize)
        assertEquals(4, config.walSegments)
        assertEquals("FSYNC", config.walMode)
        assertEquals(128 * 1024 * 1024L, config.maxWalArchiveSize)
    }

    @Test
    fun `should parse wal tuning nested under wal block`() {
        val config = DataStorageConfig.fromJson(
            JsonObject().put("wal", JsonObject()
                .put("walSegmentSize", 8 * 1024 * 1024)
                .put("walSegments", 3))
        )

        assertEquals(8 * 1024 * 1024, config.walSegmentSize)
        assertEquals(3, config.walSegments)
    }

    @Test
    fun `should keep defaults for unspecified wal fields`() {
        val config = DataStorageConfig.fromJson(JsonObject().put("walSegmentSize", 16 * 1024 * 1024))

        assertEquals(16 * 1024 * 1024, config.walSegmentSize)
        assertEquals(10, config.walSegments)
        assertEquals(WALMode.LOG_ONLY.name, config.walMode)
    }
}
