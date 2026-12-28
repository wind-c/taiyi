package com.wind.taiyi.utils

import com.wind.taiyi.common.TopicFilterTree
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Assertions.*
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class TopicFilterTreeTest {

  @Test
  // 验证精确层级、单层和多层通配符按顺序匹配，并保留末尾空层级。
  fun matchingVisitsExactBeforePlusAndHash() {
    val filters = listOf("a/", "a/+", "a/#", "+/", "+/#", "#")
    filters.reversed().forEach { tree.addSubscription(it, it) }

    val matches = mutableListOf<String>()
    tree.findMatchingSubscribers3("a/") { matches.addAll(it.subscribers) }

    assertEquals(filters, matches)
  }

  @Test
  // 验证根级过滤器保留空层级，并隔离以美元符号开头的主题。
  fun rootMatchingPreservesTopicLevelsAndDollarBoundary() {
    val tree = TopicFilterTree<String>()
    listOf("#", "+/status", "/status", "status", "\$SYS/#", "a/#", "a//b", "a/b").forEach {
      tree.addSubscription(it, it)
    }

    assertEquals(setOf("#", "+/status", "/status"), tree.findMatchingSubscribers2("/status"))
    assertEquals(setOf("#", "status"), tree.findMatchingSubscribers2("status"))
    assertEquals(setOf("\$SYS/#"), tree.findMatchingSubscribers2("\$SYS/status"))
    assertEquals(setOf("\$SYS/#"), tree.findMatchingSubscribers2("\$SYS"))
    assertEquals(setOf("#", "a/#"), tree.findMatchingSubscribers2("a"))
    assertEquals(setOf("#", "a/#", "a//b"), tree.findMatchingSubscribers2("a//b"))
    assertTrue(tree.removeSubscription("/status", "/status"))
    assertEquals(setOf("#", "+/status"), tree.findMatchingSubscribers2("/status"))
  }

  private lateinit var tree: TopicFilterTree<String>

  @BeforeEach
  fun setUp() {
    tree = TopicFilterTree()
  }

  @Test
  fun `test addSubscription with exact topic`() {
    assertTrue(tree.addSubscription("home/living/temperature", "client1"))
    assertTrue(tree.addSubscription("home/living/humidity", "client2"))

    val subscribers = tree.getExactSubscribers("home/living/temperature")
    assertEquals(1, subscribers.size)
    assertTrue(subscribers.contains("client1"))
  }

  @Test
  fun `test addSubscription with single level wildcard`() {
    assertTrue(tree.addSubscription("home/+/temperature", "client1"))

    val subscribers = tree.getExactSubscribers("home/+/temperature")
    assertEquals(1, subscribers.size)
    assertTrue(subscribers.contains("client1"))
  }

  @Test
  fun `test addSubscription with multi level wildcard`() {
    assertTrue(tree.addSubscription("home/#", "client1"))

    val subscribers = tree.getExactSubscribers("home/#")
    assertEquals(1, subscribers.size)
    assertTrue(subscribers.contains("client1"))
  }

  @Test
  fun `test removeSubscription`() {
    tree.addSubscription("home/living/temperature", "client1")
    tree.addSubscription("home/living/temperature", "client2")

    assertTrue(tree.removeSubscription("home/living/temperature", "client1"))

    val subscribers = tree.getExactSubscribers("home/living/temperature")
    assertEquals(1, subscribers.size)
    assertFalse(subscribers.contains("client1"))
    assertTrue(subscribers.contains("client2"))
  }

  @Test
  fun `test removeSubscriptionIf`() {
    tree.addSubscription("home/living/temperature", "client1")
    tree.addSubscription("home/living/temperature", "client2")

    assertTrue(tree.removeSubscriptionIf("home/living/temperature") { it == "client1" })

    val subscribers = tree.getExactSubscribers("home/living/temperature")
    assertEquals(1, subscribers.size)
    assertTrue(subscribers.contains("client2"))
  }

  @Test
  fun `test findMatchingSubscribers2 with exact match`() {
    tree.addSubscription("home/living/temperature", "client1")
    tree.addSubscription("home/kitchen/temperature", "client2")

    val result = tree.findMatchingSubscribers2("home/living/temperature")
    assertEquals(1, result.size)
    assertTrue(result.contains("client1"))
  }

  @Test
  fun `test findMatchingSubscribers2 with single level wildcard`() {
    tree.addSubscription("home/+/temperature", "client1")
    tree.addSubscription("home/living/humidity", "client2")

    val result = tree.findMatchingSubscribers2("home/living/temperature")
    assertEquals(1, result.size)
    assertTrue(result.contains("client1"))
  }

  @Test
  fun `test findMatchingSubscribers2 with multi level wildcard`() {
    tree.addSubscription("home/#", "client1")
    tree.addSubscription("office/temperature", "client2")

    val result = tree.findMatchingSubscribers2("home/living/temperature")
    assertEquals(1, result.size)
    assertTrue(result.contains("client1"))

    val result2 = tree.findMatchingSubscribers2("office/temperature")
    assertEquals(1, result2.size)
    assertTrue(result2.contains("client2"))
  }

  @Test
  fun `test findMatchingSubscribers1 with exact match`() {
    tree.addSubscription("home/living/temperature", "client1")
    tree.addSubscription("home/living/humidity", "client2")

    val result = tree.findMatchingSubscribers1("home/living/temperature")
    assertEquals(1, result.size)
    assertTrue(result["client1"]?.contains("home/living/temperature") ?: false)
  }

  @Test
  fun `test findMatchingSubscribers1 with wildcard patterns`() {
    tree.addSubscription("home/+/temperature", "client1")
    tree.addSubscription("home/#", "client2")
    tree.addSubscription("sensor/+/data", "client3")

    val result = tree.findMatchingSubscribers1("home/living/temperature")
    assertEquals(2, result.size)
    assertTrue(result["client1"]?.contains("home/+/temperature") ?: false)
    assertTrue(result["client2"]?.contains("home/#") ?: false)
  }

  @Test
  fun `test findMatchingSubscribers3 with exact match`() {
    tree.addSubscription("device/sensor/temperature", "client1")
    tree.addSubscription("device/sensor/humidity", "client2")

    val result = mutableMapOf<String, MutableSet<String>>()
    tree.findMatchingSubscribers3("device/sensor/temperature") { node ->
      node.subscribers.forEach {
        result.computeIfAbsent(it) { mutableSetOf() }.add(node.topicFilter?: "")
      }
    }

    assertEquals(1, result.size)
    assertTrue(result["client1"]?.contains("device/sensor/temperature") ?: false)
  }

  @Test
  fun `test findMatchingSubscribers3 with multi-level wildcard`() {
    tree.addSubscription("device/#", "client1")
    tree.addSubscription("device/sensor/+", "client2")
    tree.addSubscription("device/sensor/#", "client2")
    tree.addSubscription("home/+/temperature", "client3")

    val result = mutableMapOf<String, MutableSet<String>>()
    tree.findMatchingSubscribers3("device/sensor/temperature") { node ->
      node.subscribers.forEach {
        result.computeIfAbsent(it) { mutableSetOf() }.add(node.topicFilter?: "")
      }
    }
    assertEquals(2, result.size)
    assertTrue(result["client1"]?.contains("device/#") ?: false)
    assertTrue(result["client2"]?.contains("device/sensor/+") ?: false)
    assertTrue(result["client2"]?.contains("device/sensor/#") ?: false)
  }

  @Test
  fun `test getAllSubscribers`() {
    tree.addSubscription("home/living/temperature", "client1")
    tree.addSubscription("home/+/humidity", "client2")
    tree.addSubscription("office/#", "client3")

    val allSubscribers = tree.getAllSubscribers()
    assertEquals(3, allSubscribers.size)
    assertTrue(allSubscribers.containsAll(listOf("client1", "client2", "client3")))
  }

  @Test
  fun `test clear`() {
    tree.addSubscription("home/living/temperature", "client1")
    tree.addSubscription("home/+/humidity", "client2")

    tree.clear()

    val allSubscribers = tree.getAllSubscribers()
    assertTrue(allSubscribers.isEmpty())

    val stats = tree.getStats()
    assertEquals(1, stats.nodeCount) // 只有根节点
    assertEquals(0, stats.subscriberCount)
  }

  @Test
  fun `test getStats`() {
    tree.addSubscription("home/living/temperature", "client1")
    tree.addSubscription("home/living/humidity", "client2")
    tree.addSubscription("office/temperature", "client3")

    val stats = tree.getStats()
    assertTrue(stats.nodeCount > 1)
    assertEquals(3, stats.subscriberCount)
    assertTrue(stats.maxDepth >= 2)
  }

  @Test
  fun `test empty topic filter`() {
    assertTrue(tree.addSubscription("", "client1"))

    val subscribers = tree.getExactSubscribers("")
    assertEquals(1, subscribers.size)
    assertTrue(subscribers.contains("client1"))
  }
}
