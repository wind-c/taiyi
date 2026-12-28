package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class SubscriptionShardingSupportTest {

    @Test
    fun `resolveResponsibleNodes deduplicates owners that serve multiple shard keys`() {
        val nodes = resolveResponsibleNodes(
            topic = "sensor/temp/room1",
            shardKeyGenerator = ShardingKeyGenerator()
        ) { shardKey ->
            when (shardKey) {
                "sensor/temp" -> "node-a"
                "sensor" -> "node-a"
                else -> null
            }
        }

        assertEquals(setOf("node-a"), nodes)
    }

    @Test
    fun `resolveResponsibleNodes keeps all distinct owners for a topic`() {
        val nodes = resolveResponsibleNodes(
            topic = "sensor/temp/room1",
            shardKeyGenerator = ShardingKeyGenerator()
        ) { shardKey ->
            when (shardKey) {
                "sensor/temp" -> "node-a"
                "sensor" -> "node-b"
                else -> null
            }
        }

        assertEquals(setOf("node-a", "node-b"), nodes)
    }

    @Test
    fun `resolveClusterType falls back to application cluster manager when local config missing`() {
        val clusterType = resolveClusterType(JsonObject(), "Ignite")

        assertEquals("ignite", clusterType)
    }

    @Test
    fun `resolveVirtualNodeCount falls back when local sharding config missing`() {
        val virtualNodeCount = resolveVirtualNodeCount(JsonObject(), 180)

        assertEquals(180, virtualNodeCount)
    }

    @Test
    fun `isTopologyChangeError detects nested topology exceptions`() {
        val error = IllegalStateException(
            "wrapper",
            RuntimeException("Topology was changed. Please retry on stable topology.")
        )

        assertTrue(isTopologyChangeError(error))
    }

    @Test
    fun `isTopologyChangeError ignores non topology errors`() {
        val error = IllegalStateException("some other failure")

        assertFalse(isTopologyChangeError(error))
    }
}
