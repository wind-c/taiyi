package com.wind.taiyi.utils

import com.wind.taiyi.common.TopicFilterTree
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.BeforeEach
import kotlin.system.measureTimeMillis
import kotlin.random.Random
import kotlin.test.assertTrue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class TopicFilterTreePerformanceTest {

  private lateinit var tree: TopicFilterTree<String>
  private val random = Random(42) // 固定种子确保可重复性

  @BeforeEach
  fun setUp() {
    tree = TopicFilterTree()
  }

  @Test
  fun `performance test - large scale subscription`() {
    val subscriberCount = 10000
    val topicLevels = listOf("home", "office", "factory", "warehouse")
    val devices = listOf("temperature", "humidity", "pressure", "light")

    println("=== 大规模订阅性能测试 ===")

    // 测试添加订阅性能
    val addTime = measureTimeMillis {
      repeat(subscriberCount) { i ->
        val level1 = topicLevels.random(random)
        val level2 = "room${random.nextInt(100)}"
        val level3 = devices.random(random)
        val topicFilter = "$level1/$level2/$level3"
        tree.addSubscription(topicFilter, "client$i")
      }
    }

    println("添加 $subscriberCount 个订阅耗时: ${addTime}ms")
    println("平均每个订阅: ${addTime.toDouble() / subscriberCount}ms")

    val stats = tree.getStats()
    println("树统计: $stats")
    assertTrue(stats.subscriberCount == subscriberCount)
    assertTrue(stats.nodeCount > 1)
    assertTrue(stats.maxDepth == 3)
  }

  @Test
  fun `performance test - wildcard subscription matching`() {
    // 准备测试数据
    val setupTime = measureTimeMillis {
      // 添加各种通配符订阅
      repeat(1000) { i ->
        tree.addSubscription("home/+/temperature", "temp_client$i")
        tree.addSubscription("office/#", "office_client$i")
        tree.addSubscription("+/bedroom/+", "bedroom_client$i")
      }
    }

    println("=== 通配符匹配性能测试 ===")
    println("设置耗时: ${setupTime}ms")

    // 测试匹配性能
    val testTopics = listOf(
      "home/room1/temperature",
      "office/floor1/room2/humidity",
      "factory/bedroom/light",
      "home/kitchen/pressure"
    )

    var totalMatches = 0
    val matchTime = measureTimeMillis {
      repeat(10000) {
        val topic = testTopics.random(random)
        totalMatches += tree.findMatchingSubscribers1(topic).size
      }
    }

    println("10000次匹配查询耗时: ${matchTime}ms")
    println("平均每次查询: ${matchTime.toDouble() / 10000}ms")
    assertTrue(totalMatches > 0)
  }

  @Test
  fun `performance test - subscription removal`() {
    val subscriberCount = 5000
    val subscribers = mutableListOf<String>()

    // 添加订阅
    repeat(subscriberCount) { i ->
      val clientId = "client$i"
      subscribers.add(clientId)
      tree.addSubscription("home/room${i % 100}/temperature", clientId)
      tree.addSubscription("office/+/humidity", clientId)
    }

    println("=== 订阅移除性能测试 ===")

    // 测试单个移除性能
    val singleRemoveTime = measureTimeMillis {
      repeat(1000) {
        val clientId = subscribers.random(random)
        tree.removeSubscription("home/room${random.nextInt(100)}/temperature", clientId)
      }
    }

    println("1000次单个移除耗时: ${singleRemoveTime}ms")
    assertTrue(tree.getStats().subscriberCount <= subscriberCount * 2)
  }

  @Test
  fun `performance test - memory efficiency`() {
    println("=== 内存效率测试 ===")

    val initialStats = tree.getStats()
    println("初始状态: $initialStats")

    // 添加大量订阅
    repeat(5000) { i ->
      tree.addSubscription("level1/level2/level3/device$i", "client$i")
    }

    val afterAddStats = tree.getStats()
    println("添加5000个订阅后: $afterAddStats")

    // 移除所有订阅
    val removeTime = measureTimeMillis {
      repeat(5000) { i ->
        tree.removeSubscription("level1/level2/level3/device$i", "client$i")
      }
    }

    val afterRemoveStats = tree.getStats()
    println("移除所有订阅后: $afterRemoveStats")
    println("移除耗时: ${removeTime}ms")

    // 验证内存清理效果
    assertTrue(afterRemoveStats.subscriberCount == 0)
    println("节点清理效果: ${afterAddStats.nodeCount} -> ${afterRemoveStats.nodeCount}")
  }

  @Test
  fun `performance test - concurrent mixed access`() {
    println("=== 并发混合访问测试 ===")

    // 预填充数据
    repeat(1000) { i ->
      tree.addSubscription("home/room$i/+", "client$i")
      tree.addSubscription("office/#", "office_client$i")
    }

    // 模拟并发读写操作
    val operations = 10000
    val errors = AtomicInteger(0)
    val concurrentTime = measureTimeMillis {
      val executor = Executors.newFixedThreadPool(4)
      repeat(operations) { i ->
        executor.execute {
          runCatching {
            when (i % 4) {
              0 -> tree.addSubscription("temp/room${i % 100}/sensor", "temp_client$i")
              1 -> tree.findMatchingSubscribers1("home/room${i % 100}/temperature")
              2 -> tree.findMatchingSubscribers1("office/floor1/room${i % 50}")
              3 -> tree.removeSubscription("temp/room${i % 100}/sensor", "temp_client$i")
            }
          }.onFailure {
            errors.incrementAndGet()
          }
        }
      }
      executor.shutdown()
      assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS))
    }

    println("$operations 次混合操作耗时: ${concurrentTime}ms")
    println("平均每次操作: ${concurrentTime.toDouble() / operations}ms")

    val finalStats = tree.getStats()
    println("最终状态: $finalStats")
    assertTrue(errors.get() == 0)
    assertTrue(finalStats.subscriberCount >= 2000)
  }
}
