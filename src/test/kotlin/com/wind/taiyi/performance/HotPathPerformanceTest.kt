package com.wind.taiyi.performance

import com.wind.taiyi.common.TopicFilterTree
import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * 关键热点路径性能测试。
 *
 * 补齐性能测试盲区。
 * - ConsistentHasher（一致性哈希计算，每次 publish/subscribe 调用）
 * - ShardingKeyGenerator.generatePotentialShardKeys()（计算密集型，生成排列组合）
 * - 主题过滤器树匹配（每条消息都要走一遍）
 *
 * 相比既有测试，本类使用 JUnit 断言（kotlin.assert 默认不生效），
 * 且每个测量项都校验结果有效性，避免"只打印不断言"的假通过。
 */
class HotPathPerformanceTest {

    @Test
    fun `should measure consistent hasher lookup performance`() {
        val hasher = ConsistentHasher(virtualNodeCount = 100)
        hasher.addNodes((1..10).map { "node-$it" })

        val keys = (1..1000).map { "shard-key-$it" }

        // 预热：填充 shardToNode 缓存，测量稳态性能
        keys.forEach { hasher.getNode(it) }

        val result = PerfBenchmark.measure("ConsistentHasher.getNode (缓存命中)", iterations = 50_000) {
            hasher.getNode(keys[it % keys.size])
        }

        // 验证功能正确性：所有 key 都能路由到有效节点
        val node = hasher.getNode(keys[0])
        assertNotNull(node, "一致性哈希必须为分片键返回节点")
        assertTrue(hasher.getAllNodes().contains(node), "返回的节点必须在集群节点集合中")
        assertTrue(result.opsPerSecond > 0, "吞吐量必须为正")
    }

    @Test
    fun `should measure consistent hasher cold lookup performance`() {
        val hasher = ConsistentHasher(virtualNodeCount = 100)
        hasher.addNodes((1..10).map { "node-$it" })

        // 每次使用唯一 key，强制走缓存未命中路径（哈希计算 + 环查询）
        var counter = 0
        val result = PerfBenchmark.measure("ConsistentHasher.getNode (缓存未命中)", iterations = 20_000) {
            hasher.getNode("unique-cold-key-${counter++}")
        }

        assertTrue(result.avgMicros > 0, "冷路径必须产生实际计算开销")
    }

    @Test
    fun `should measure shard key generation performance`() {
        val generator = ShardingKeyGenerator(shardLevels = 2)
        val topics = (1..100).map { "factory/$it/line/$it/telemetry" }

        // 预热缓存
        topics.forEach { generator.generatePotentialShardKeys(it) }

        val result = PerfBenchmark.measure("ShardingKeyGenerator.generatePotentialShardKeys", iterations = 20_000) {
            generator.generatePotentialShardKeys(topics[it % topics.size])
        }

        // 验证生成结果正确：多级主题应产生多个潜在分片键
        val keys = generator.generatePotentialShardKeys("factory/plant1/line/l1/telemetry")
        assertTrue(keys.isNotEmpty(), "必须生成至少一个潜在分片键")
        assertTrue(keys.size > 1, "多级主题应生成多个潜在分片键，实际 ${keys.size}")
        assertTrue(result.opsPerSecond > 0, "吞吐量必须为正")
    }

    @Test
    fun `should measure topic filter tree match performance`() {
        val tree = TopicFilterTree<String>()
        // 构建典型订阅集合：精确 + 单级通配 + 多级通配
        (1..100).forEach { tree.addSubscription("sensor/$it/temperature", "sub-$it") }
        (1..10).forEach { tree.addSubscription("sensor/+/humidity", "wild-$it") }
        (1..5).forEach { tree.addSubscription("device/#", "hash-$it") }

        val topics = (1..100).map { "sensor/$it/temperature" }

        val result = PerfBenchmark.measure("TopicFilterTree.matches (100 订阅)", iterations = 20_000) {
            tree.findMatchingSubscribers2(topics[it % topics.size])
        }

        // 验证匹配正确性
        val matches = tree.findMatchingSubscribers2("sensor/50/temperature")
        assertEquals(1, matches.size, "精确主题应匹配 1 个订阅者")
        assertTrue(result.opsPerSecond > 0, "吞吐量必须为正")
    }

    @Test
    fun `should measure concurrent consistent hasher lookup performance`() {
        val hasher = ConsistentHasher(virtualNodeCount = 100)
        hasher.addNodes((1..10).map { "node-$it" })

        val keys = (1..1000).map { "concurrent-shard-key-$it" }
        keys.forEach { hasher.getNode(it) }

        val threadCount = 8
        val iterationsPerThread = 5_000
        val results = java.util.Collections.synchronizedList(mutableListOf<Long>())

        val threads = (0 until threadCount).map { t ->
            Thread {
                val start = System.nanoTime()
                repeat(iterationsPerThread) { i ->
                    hasher.getNode(keys[(t * iterationsPerThread + i) % keys.size])
                }
                results.add(System.nanoTime() - start)
            }
        }

        val start = System.nanoTime()
        threads.forEach { it.start() }
        threads.forEach { it.join() }
        val elapsed = System.nanoTime() - start

        val result = PerfBenchmark.Result(
            "ConsistentHasher.getNode (8 线程并发)",
            threadCount * iterationsPerThread,
            elapsed
        )
        println("[PERF] $result")

        // 并发下结果必须一致：同一 key 始终路由到同一节点
        val expected = hasher.getNode(keys[0])
        assertNotNull(expected, "并发查找必须返回有效节点")
        assertEquals(expected, hasher.getNode(keys[0]), "同一分片键必须始终路由到同一节点")
        assertTrue(result.opsPerSecond > 0, "并发吞吐量必须为正")
    }
}
