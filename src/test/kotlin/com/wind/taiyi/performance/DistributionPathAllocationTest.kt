package com.wind.taiyi.performance

import com.sun.management.ThreadMXBean
import com.wind.taiyi.common.TopicFilterTree
import com.wind.taiyi.utils.TopicMatcher
import org.junit.jupiter.api.Test
import java.lang.management.ManagementFactory

/**
 * 本地分发路径的分配量测量 + 订阅树组装方式的同 JVM A/B。
 *
 * 一次 publish 在单节点上的分发路径大致是：
 *   订阅树匹配（每消息 1 次）→ 每个订阅者 1 次主题匹配 → 每个订阅者 1 次投递
 *
 * A/B 部分用公开的 findMatchingSubscribers3 驱动"旧(Set) / 新(List)"两种组装方式，
 * 两者遍历完全相同，只有结果容器的分配不同，因此比值可信。
 */
class DistributionPathAllocationTest {

    private val clientCount = 20
    private val filter = "sensor/room1/temperature"
    private val topic = "sensor/room1/temperature"

    private fun buildTree(): TopicFilterTree<String> {
        val tree = TopicFilterTree<String>()
        for (i in 0 until clientCount) {
            tree.addSubscription(filter, "client$i")
        }
        return tree
    }

    @Test
    fun `measure topic tree lookup and topic matching allocations`() {
        val bean = ManagementFactory.getThreadMXBean() as ThreadMXBean
        val tid = Thread.currentThread().threadId()
        val tree = buildTree()
        val rounds = 200_000

        // 预热
        var warm = 0
        for (i in 0 until 20_000) {
            warm += tree.findMatchingSubscribers1(topic).size
            for (c in 0 until clientCount) warm += if (TopicMatcher.matches(filter, topic)) 1 else 0
        }
        if (warm < 0) throw IllegalStateException("unreachable")

        // 1) 订阅树匹配（当前实现）
        val treeAllocBefore = bean.getThreadAllocatedBytes(tid)
        val treeTimeBefore = System.nanoTime()
        var acc = 0
        for (i in 0 until rounds) {
            acc += tree.findMatchingSubscribers1(topic).size
        }
        val treeNs = System.nanoTime() - treeTimeBefore
        val treeBytes = bean.getThreadAllocatedBytes(tid) - treeAllocBefore

        // 2) 每个订阅者一次主题匹配
        val matchAllocBefore = bean.getThreadAllocatedBytes(tid)
        val matchTimeBefore = System.nanoTime()
        var hits = 0
        for (i in 0 until rounds) {
            for (c in 0 until clientCount) {
                if (TopicMatcher.matches(filter, topic)) hits++
            }
        }
        val matchNs = System.nanoTime() - matchTimeBefore
        val matchBytes = bean.getThreadAllocatedBytes(tid) - matchAllocBefore

        if (acc + hits < 0) throw IllegalStateException("unreachable")

        println(
            "[PERF] distribution-path ops=$rounds clients=$clientCount " +
                "treeLookup=${"%.0f".format(treeNs.toDouble() / rounds)}ns/op ${"%.0f".format(treeBytes.toDouble() / rounds)}B/op " +
                "topicMatch=${"%.0f".format(matchNs.toDouble() / (rounds * clientCount))}ns/op ${"%.1f".format(matchBytes.toDouble() / (rounds * clientCount))}B/op"
        )
    }

    @Test
    fun `report set versus list versus reusable accumulator assembly`() {
        val bean = ManagementFactory.getThreadMXBean() as ThreadMXBean
        val tid = Thread.currentThread().threadId()
        val tree = buildTree()
        val acc = com.wind.taiyi.common.SubscriberMatchAccumulator<String>()
        val rounds = 200_000

        // 预热
        var warm = 0
        for (i in 0 until 20_000) {
            warm += assembleWithSet(tree, topic).size
            warm += assembleWithList(tree, topic).size
            tree.findMatchingSubscribersInto(topic, acc)
            warm += acc.size
        }
        if (warm < 0) throw IllegalStateException("unreachable")

        // 旧实现：每个订阅者一个 LinkedHashSet
        val oldAllocBefore = bean.getThreadAllocatedBytes(tid)
        val oldTimeBefore = System.nanoTime()
        var accOld = 0
        for (i in 0 until rounds) {
            accOld += assembleWithSet(tree, topic).size
        }
        val oldNs = System.nanoTime() - oldTimeBefore
        val oldBytes = bean.getThreadAllocatedBytes(tid) - oldAllocBefore

        // 中间实现：每个订阅者一个 ArrayList(1)
        val midAllocBefore = bean.getThreadAllocatedBytes(tid)
        val midTimeBefore = System.nanoTime()
        var accMid = 0
        for (i in 0 until rounds) {
            accMid += assembleWithList(tree, topic).size
        }
        val midNs = System.nanoTime() - midTimeBefore
        val midBytes = bean.getThreadAllocatedBytes(tid) - midAllocBefore

        // 新实现：结果写入可复用累加器
        val newAllocBefore = bean.getThreadAllocatedBytes(tid)
        val newTimeBefore = System.nanoTime()
        var accNew = 0
        for (i in 0 until rounds) {
            tree.findMatchingSubscribersInto(topic, acc)
            accNew += acc.size
        }
        val newNs = System.nanoTime() - newTimeBefore
        val newBytes = bean.getThreadAllocatedBytes(tid) - newAllocBefore

        assertTrue(accOld == accMid && accMid == accNew, "all variants must find the same subscribers")

        println(
            "[PERF] tree-assembly A/B ops=$rounds clients=$clientCount " +
                "set=${"%.0f".format(oldNs.toDouble() / rounds)}ns/op ${"%.0f".format(oldBytes.toDouble() / rounds)}B/op " +
                "list=${"%.0f".format(midNs.toDouble() / rounds)}ns/op ${"%.0f".format(midBytes.toDouble() / rounds)}B/op " +
                "accumulator=${"%.0f".format(newNs.toDouble() / rounds)}ns/op ${"%.0f".format(newBytes.toDouble() / rounds)}B/op " +
                "speedup=${"%.2f".format(oldNs.toDouble() / newNs.toDouble())}x " +
                "allocSaved=${"%.0f".format((oldBytes - newBytes).toDouble() / rounds)}B/op"
        )
    }

    /** 旧实现：结果容器为 LinkedHashSet */
    private fun assembleWithSet(tree: TopicFilterTree<String>, topic: String): Map<String, MutableSet<String>> {
        val result = mutableMapOf<String, MutableSet<String>>()
        tree.findMatchingSubscribers3(topic) { node ->
            val tf = node.topicFilter ?: return@findMatchingSubscribers3
            node.subscribers.forEach {
                result.computeIfAbsent(it) { mutableSetOf() }.add(tf)
            }
        }
        return result
    }

    /** 新实现：结果容器为 ArrayList(1) */
    private fun assembleWithList(tree: TopicFilterTree<String>, topic: String): Map<String, MutableList<String>> {
        val result = mutableMapOf<String, MutableList<String>>()
        tree.findMatchingSubscribers3(topic) { node ->
            val tf = node.topicFilter ?: return@findMatchingSubscribers3
            node.subscribers.forEach {
                result.computeIfAbsent(it) { ArrayList<String>(1) }.add(tf)
            }
        }
        return result
    }

    private fun assertTrue(condition: Boolean, message: String) {
        if (!condition) throw IllegalStateException(message)
    }
}
