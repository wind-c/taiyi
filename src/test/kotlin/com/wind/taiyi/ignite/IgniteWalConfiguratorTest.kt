package com.wind.taiyi.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.config.IgniteConfig
import com.wind.taiyi.storage.ignite.IgniteConfigurator
import io.vertx.core.json.JsonObject
import org.apache.ignite.configuration.WALMode
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

/**
 * 验证 Ignite WAL 调优参数被正确映射到 Ignite 的 DataStorageConfiguration。
 *
 * 目的：控制 WAL 段预分配带来的磁盘占用（默认 10 段 x 64MB = 640MB/节点）。
 */
class IgniteWalConfiguratorTest {

    @Test
    fun `should apply wal tuning to ignite data storage configuration`() {
        Application.nodeId = "ignite-wal-configurator-test"

        val config = IgniteConfigurator.createConfiguration(
            IgniteConfig.fromJson(baseIgniteJson())
        )

        val storage = config.dataStorageConfiguration
        assertEquals(16 * 1024 * 1024, storage.walSegmentSize)
        assertEquals(4, storage.walSegments)
        assertEquals(WALMode.FSYNC, storage.walMode)
        assertEquals(128 * 1024 * 1024L, storage.maxWalArchiveSize)
    }

    @Test
    fun `should apply wal tuning from json configuration`() {
        Application.nodeId = "ignite-wal-configurator-test"

        val config = IgniteConfigurator.createConfiguration(baseIgniteJson())

        val storage = config.dataStorageConfiguration
        assertEquals(16 * 1024 * 1024, storage.walSegmentSize)
        assertEquals(4, storage.walSegments)
        assertEquals(WALMode.FSYNC, storage.walMode)
    }

    @Test
    fun `should keep ignite default wal settings when not configured`() {
        Application.nodeId = "ignite-wal-configurator-test"

        val config = IgniteConfigurator.createConfiguration(
            IgniteConfig.fromJson(baseIgniteJson().put("dataStorageConfiguration", JsonObject()
                .put("defaultDataRegionConfiguration", JsonObject()
                    .put("name", "default")
                    .put("initialSize", 64L * 1024L * 1024L)
                    .put("maxSize", 128L * 1024L * 1024L)
                    .put("persistenceEnabled", false)
                    .put("metricsEnabled", false))))
        )

        val storage = config.dataStorageConfiguration
        assertEquals(64 * 1024 * 1024, storage.walSegmentSize)
        assertEquals(10, storage.walSegments)
        assertEquals(WALMode.LOG_ONLY, storage.walMode)
    }

    private fun baseIgniteJson(): JsonObject {
        return JsonObject()
            .put("instanceName", "ignite-wal-configurator-test")
            .put("dataStorageConfiguration", JsonObject()
                .put("walSegmentSize", 16 * 1024 * 1024)
                .put("walSegments", 4)
                .put("walMode", "FSYNC")
                .put("maxWalArchiveSize", 128 * 1024 * 1024L)
                .put("defaultDataRegionConfiguration", JsonObject()
                    .put("name", "default")
                    .put("initialSize", 64L * 1024L * 1024L)
                    .put("maxSize", 128L * 1024L * 1024L)
                    .put("persistenceEnabled", false)
                    .put("metricsEnabled", false)))
    }
}
