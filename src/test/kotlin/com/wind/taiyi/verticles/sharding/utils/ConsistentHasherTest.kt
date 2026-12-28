package com.wind.taiyi.verticles.sharding.utils

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class ConsistentHasherTest {
    @Test
    // 节点加入后，已有路由按新哈希环重新分配。
    fun getNode_RepeatedLookupsAfterJoin_MatchFreshCluster() {
        val hasher = ConsistentHasher().apply { addNode("node-a") }
        val shardKeys = (1..1_024).map { "tenant-$it/events" }
        assertEquals(setOf("node-a"), shardKeys.map(hasher::getNode).toSet())

        hasher.addNode("node-b")

        val fresh = ConsistentHasher().apply { addNodes(listOf("node-a", "node-b")) }
        val expected = shardKeys.map(fresh::getNode)
        assertTrue("node-b" in expected, "The added node must acquire some warmed shard keys")
        assertEquals(expected, shardKeys.map(hasher::getNode))
    }

    @Test
    // 成员查询返回的集合对应查询当时的拓扑。
    fun getAllNodes_AddAndRemove_PreservePriorMembershipSnapshots() {
        val hasher = ConsistentHasher().apply { addNode("node-a") }
        val beforeJoin = hasher.getAllNodes()

        hasher.addNodes(listOf("node-b", "node-c"))
        val afterJoin = hasher.getAllNodes()
        hasher.removeNodes(listOf("node-a", "node-b"))

        assertEquals(setOf("node-a"), beforeJoin)
        assertEquals(setOf("node-a", "node-b", "node-c"), afterJoin)
        assertEquals(setOf("node-c"), hasher.getAllNodes())
    }

    @Test
    // 高基数分片键不会持续扩大路由缓存。
    fun getNode_ManyDistinctKeys_KeepRouteCacheBounded() {
        val hasher = ConsistentHasher().apply { addNode("node-a") }

        repeat(25_000) { index ->
            assertEquals("node-a", hasher.getNode("tenant-$index/events"))
        }

        val cachedShards = hasher.getStats().getValue("cachedShards") as Int
        assertTrue(cachedShards <= 10_000, "Expected a bounded route cache, found $cachedShards keys")
    }
}
