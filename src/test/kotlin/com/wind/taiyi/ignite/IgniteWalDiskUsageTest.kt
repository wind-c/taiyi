package com.wind.taiyi.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.config.IgniteConfig
import com.wind.taiyi.storage.ignite.IgniteConfigurator
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.File
import java.nio.file.Files

/**
 * 集成验证：Ignite 启动时预分配的 WAL 段文件占用的磁盘空间。
 *
 * 背景：Ignite 启动时创建 walSegments 个 WAL 段文件，每段固定 walSegmentSize 字节并零填满，
 * 与实际写入的数据量无关。这是本地 db 目录占用上 G 的根因。
 */
class IgniteWalDiskUsageTest {

    @Test
    fun `should limit preallocated wal disk usage by wal tuning`() {
        Application.nodeId = "ignite-wal-disk-usage-test"

        val workDir = Files.createTempDirectory("ignite-wal-usage").toFile()
        val igniteCfg = IgniteConfigurator.createConfiguration(
            IgniteConfig.fromJson(
                JsonObject()
                    .put("instanceName", "ignite-wal-disk-usage-test")
                    .put("dataStorageConfiguration", JsonObject()
                        .put("walSegmentSize", 4 * 1024 * 1024)
                        .put("walSegments", 3)
                        .put("defaultDataRegionConfiguration", JsonObject()
                            .put("name", "default")
                            .put("initialSize", 64L * 1024L * 1024L)
                            .put("maxSize", 128L * 1024L * 1024L)
                            .put("persistenceEnabled", true)))
            )
        )

        val storageCfg = igniteCfg.dataStorageConfiguration
        storageCfg.storagePath = File(workDir, "db").absolutePath
        storageCfg.walPath = File(workDir, "db/wal").absolutePath
        storageCfg.walArchivePath = File(workDir, "db/wal-archive").absolutePath

        val ignite = Ignition.start(igniteCfg)
        try {
            ignite.cluster().state(ClusterState.ACTIVE)
            ignite.cluster().active(true)

            val walDir = File(workDir, "db/wal")
            val deadline = System.currentTimeMillis() + 30_000
            var segments: List<File> = emptyList()
            while (System.currentTimeMillis() < deadline) {
                segments = walDir.walkTopDown().filter { it.isFile && it.name.endsWith(".wal") }.toList()
                if (segments.size >= 3) break
                Thread.sleep(200)
            }

            assertTrue(
                segments.size == 3,
                "Expected 3 preallocated WAL segments, got: ${segments.size} (${segments.map { it.name }})"
            )

            val totalBytes = segments.sumOf { it.length() }
            val expectedBytes = 3L * 4L * 1024L * 1024L

            assertTrue(
                totalBytes == expectedBytes,
                "Expected WAL segments to occupy exactly $expectedBytes bytes, got: $totalBytes"
            )
        } finally {
            ignite.close()
            workDir.deleteRecursively()
        }
    }
}
