package com.wind.taiyi.common

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * 订阅匹配结果聚合器（可复用）的行为与语义一致性测试。
 */
class SubscriberMatchAccumulatorTest {

    private fun buildTree(): TopicFilterTree<String> {
        val tree = TopicFilterTree<String>()
        // 同一客户端订阅多个过滤器 —— 必须聚合为一条记录
        tree.addSubscription("sensor/+/temp", "client1")
        tree.addSubscription("sensor/#", "client1")
        tree.addSubscription("sensor/room1/temp", "client2")
        tree.addSubscription("device/+/status", "client3")
        tree.addSubscription("sensor/room1/temp", "client4")
        return tree
    }

    @Test
    fun `accumulates multiple filters of the same client into one entry`() {
        val acc = SubscriberMatchAccumulator<String>()
        acc.add("c1", "a/#")
        acc.add("c2", "b/+")
        acc.add("c1", "a/+")

        assertEquals(2, acc.size)
        assertEquals("c1", acc.clientAt(0))
        assertEquals(listOf("a/#", "a/+"), acc.filtersAt(0))
        assertEquals("c2", acc.clientAt(1))
        assertEquals(listOf("b/+"), acc.filtersAt(1))
    }

    @Test
    fun `reset clears previous result but keeps capacity for reuse`() {
        val acc = SubscriberMatchAccumulator<String>()
        acc.add("c1", "a")
        acc.add("c2", "b")
        assertEquals(2, acc.size)

        acc.reset()
        assertEquals(0, acc.size)

        // 复用后不能残留上一轮的数据
        acc.add("c3", "c")
        assertEquals(1, acc.size)
        assertEquals("c3", acc.clientAt(0))
        assertEquals(listOf("c"), acc.filtersAt(0))
    }

    @Test
    fun `repeated rounds do not leak stale entries`() {
        val acc = SubscriberMatchAccumulator<String>()
        // 第一轮：20 个客户端
        for (i in 0 until 20) acc.add("c$i", "f")
        assertEquals(20, acc.size)

        // 第二轮：3 个客户端
        acc.reset()
        for (i in 0 until 3) acc.add("d$i", "g")
        assertEquals(3, acc.size)
        assertEquals("d0", acc.clientAt(0))
        assertEquals("d2", acc.clientAt(2))
    }

    @Test
    fun `accumulator result equals the map based tree result`() {
        val tree = buildTree()
        val acc = SubscriberMatchAccumulator<String>()
        val topics = listOf(
            "sensor/room1/temp",
            "sensor/room2/temp",
            "sensor/anything/deep/path",
            "device/abc/status",
            "other/topic"
        )

        for (topic in topics) {
            val expected = tree.findMatchingSubscribers1(topic)
            tree.findMatchingSubscribersInto(topic, acc)

            assertEquals(expected.size, acc.size, "client count diverged for topic='$topic'")

            val actual = (0 until acc.size).associate { acc.clientAt(it) to acc.filtersAt(it) }
            assertEquals(expected.keys.sorted(), actual.keys.sorted(), "client set diverged for topic='$topic'")
            for (client in expected.keys) {
                assertEquals(
                    expected[client]!!.sorted(),
                    actual[client]!!.sorted(),
                    "filters diverged for topic='$topic' client='$client'"
                )
            }
        }
    }

    @Test
    fun `tree writes into the provided accumulator and resets it`() {
        val tree = buildTree()
        val acc = SubscriberMatchAccumulator<String>()

        // 预置脏数据，确认 findMatchingSubscribersInto 会先 reset
        acc.add("stale", "stale")

        tree.findMatchingSubscribersInto("sensor/room1/temp", acc)

        assertTrue(acc.size > 0)
        for (i in 0 until acc.size) {
            assertTrue(acc.clientAt(i) != "stale", "stale entry must be cleared")
        }
    }
}
