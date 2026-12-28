package com.wind.taiyi.utils

import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*

class ShardingKeyGeneratorTest {

  // 测试用例使用默认配置：shardLevels=2, maxAllowedShardLevels=5, maxCacheSize=10000
  private val generator = ShardingKeyGenerator()

  @Test
  fun `generateShardKey should return correct shard key for topic filters`() {
    // 无通配符的情况
    assertEquals("sensor/temp", generator.generateShardKey("sensor/temp"))
    assertEquals("sensor/temp", generator.generateShardKey("sensor/temp/room1"))

    // 包含+通配符的情况
    assertEquals("sensor", generator.generateShardKey("sensor/+"))
    assertEquals("sensor/floor1", generator.generateShardKey("sensor/floor1/+"))

    // 包含#通配符的情况
    assertEquals("sensor", generator.generateShardKey("sensor/#"))
    assertEquals("device/type1", generator.generateShardKey("device/type1/#"))

    // 通配符在超出分片层级的位置
    assertEquals("sensor/temp", generator.generateShardKey("sensor/temp/+"))
    assertEquals("sensor/temp", generator.generateShardKey("sensor/temp/#"))
  }

  @Test
  fun `generatePotentialShardKeys should return all possible shard keys`() {
    val root = generator.generateShardKey("#")
    // 测试二级主题
    val result1 = generator.generatePotentialShardKeys("sensor/temp")
    assertEquals(setOf(root, "sensor/temp", "sensor"), result1)

    // 测试三级主题
    val result2 = generator.generatePotentialShardKeys("sensor/temp/room1")
    assertEquals(setOf(root, "sensor/temp", "sensor"), result2)

    // 测试单级主题
    val result3 = generator.generatePotentialShardKeys("sensor")
    assertEquals(setOf(root, "sensor"), result3)

    // 测试四级主题
    val result4 = generator.generatePotentialShardKeys("a/b/c/d")
    assertEquals(setOf(root, "a/b", "a"), result4)
  }

  @Test
  // 在各分片深度验证根通配符和空层级订阅的候选路由。
  fun `root wildcard and empty level filters have routable publication candidates`() {
    val ring = ConsistentHasher(16).apply { addNodes(setOf("first", "second")) }
    val routes = listOf(
      "#" to "sensor/temp",
      "+" to "sensor",
      "+/temp" to "sensor/temp",
      "+/+" to "/temp",
      "/#" to "/sensor/temp",
      "/+" to "/",
      "/" to "/",
      "//" to "//",
      "/+/temp" to "/sensor/temp",
      "/a//b/#" to "/a//b",
      "/\$SYS/#" to "/\$SYS/uptime"
    )
    for (shardLevels in 1..5) {
      val keyGenerator = ShardingKeyGenerator(shardLevels)
      for ((filter, topic) in routes) {
        val key = keyGenerator.generateShardKey(filter)
        assertNotNull(ring.getNode(key), "A shard must own '$filter' with depth $shardLevels")
        assertTrue(key in keyGenerator.generatePotentialShardKeys(topic), "'$topic' must visit the shard for '$filter'")
      }
    }
  }

  @Test
  // 系统主题分发仅查询字面前缀所在分片。
  fun `system topic routes only to literal prefixes`() {
    val root = generator.generateShardKey("#")
    val candidates = generator.generatePotentialShardKeys("\$SYS/uptime")
    assertEquals(setOf("\$SYS", "\$SYS/uptime"), candidates)
    assertFalse(root in candidates)
    assertTrue(generator.generateShardKey("\$SYS/#") in candidates)
  }

  @Test
  fun `validateTopicFilter should correctly validate filters`() {
    // 合法的过滤器
    assertTrue(generator.validateTopicFilter("sensor/temp"))
    assertTrue(generator.validateTopicFilter("sensor/+"))
    assertTrue(generator.validateTopicFilter("sensor/#"))
    assertTrue(generator.validateTopicFilter("device/type1/+"))
    assertTrue(generator.validateTopicFilter("device/type1/#"))
    assertTrue(generator.validateTopicFilter("/sensor/temp"))
    assertTrue(generator.validateTopicFilter("+"))
    assertTrue(generator.validateTopicFilter("#"))

    // 非法的过滤器
    assertFalse(generator.validateTopicFilter(""))
    assertFalse(generator.validateTopicFilter("sensor/#/room1"))
    assertFalse(generator.validateTopicFilter("sensor/#/+"))
    assertFalse(generator.validateTopicFilter("#/sensor"))
  }

  @Test
  fun `cache should work correctly`() {
    val topic = "test/cache"

    // 第一次访问应该是缓存未命中
    val firstResult = generator.generatePotentialShardKeys(topic)
    val stats1 = generator.getCacheStats()
    assertEquals(0L, stats1["cacheHits"])
    assertEquals(1L, stats1["cacheMisses"])

    // 第二次访问应该是缓存命中
    val secondResult = generator.generatePotentialShardKeys(topic)
    val stats2 = generator.getCacheStats()
    assertEquals(1L, stats2["cacheHits"])
    assertEquals(1L, stats2["cacheMisses"])

    // 结果应该一致
    assertEquals(firstResult, secondResult)

    // 清除缓存后应该重新计算
    generator.clearCache()
    val stats3 = generator.getCacheStats()
    assertEquals(0L, stats3["cacheHits"])
    assertEquals(0L, stats3["cacheMisses"])
  }

  @Test
  fun `should handle different shard levels`() {
    val generator3Levels = ShardingKeyGenerator(shardLevels = 3)

    // 测试三级分片键生成
    assertEquals("a/b/c", generator3Levels.generateShardKey("a/b/c"))
    assertEquals("a/b/c", generator3Levels.generateShardKey("a/b/c/+"))
    assertEquals("a/b/c", generator3Levels.generateShardKey("a/b/c/#"))
    assertEquals("a/b", generator3Levels.generateShardKey("a/b/+"))
    assertEquals("a/b", generator3Levels.generateShardKey("a/b/#"))
    assertEquals("a", generator3Levels.generateShardKey("a/+"))
    assertEquals("a", generator3Levels.generateShardKey("a/#"))

    // 测试潜在分片键
    val result = generator3Levels.generatePotentialShardKeys("a/b/c/d")
    assertEquals(setOf(generator3Levels.generateShardKey("#"), "a/b/c", "a/b", "a"), result)
  }
}
