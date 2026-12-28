package com.wind.taiyi.performance

import com.sun.management.ThreadMXBean
import com.wind.taiyi.utils.TopicMatcher
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.lang.management.ManagementFactory

/**
 * TopicMatcher 零分配实现 vs 原基于 split 的实现 —— 同 JVM 内 A/B 对照。
 *
 * 因为两种实现跑在同一进程、同一轮测量里，环境噪声（CPU 频率、JIT 预热、GC 状态）
 * 对两侧影响相同，因此比值可信；分配量用 ThreadMXBean 精确计量，不受噪声影响。
 */
class TopicMatcherPerformanceTest {

    private val filters = listOf(
        "sensor/room1/temperature",
        "sensor/#",
        "sensor/+/temperature",
        "device/+/status",
        "building/floor2/room8/+/air",
        "alerts/#"
    )

    private val topics = listOf(
        "sensor/room1/temperature",
        "sensor/room2/humidity",
        "device/abc/status",
        "building/floor2/room8/sensor/air",
        "alerts/critical/temp"
    )

    /** 原基于 split 的参考实现（改造前） */
    private fun referenceMatches(filter: String, topic: String): Boolean {
        if (filter == topic) return true
        if (filter == "#") return true

        val filterParts = filter.split("/")
        val topicParts = topic.split("/")

        return referenceMatchParts(filterParts, topicParts, 0, 0)
    }

    private fun referenceMatchParts(
        filterParts: List<String>,
        topicParts: List<String>,
        filterIndex: Int,
        topicIndex: Int
    ): Boolean {
        if (filterIndex >= filterParts.size) {
            return topicIndex >= topicParts.size
        }
        if (topicIndex >= topicParts.size) {
            return filterIndex == filterParts.size - 1 && filterParts[filterIndex] == "#"
        }

        val filterPart = filterParts[filterIndex]
        val topicPart = topicParts[topicIndex]

        return when (filterPart) {
            "#" -> true
            "+" -> referenceMatchParts(filterParts, topicParts, filterIndex + 1, topicIndex + 1)
            else -> {
                if (filterPart == topicPart) {
                    referenceMatchParts(filterParts, topicParts, filterIndex + 1, topicIndex + 1)
                } else {
                    false
                }
            }
        }
    }

    @Test
    fun `report zero alloc matcher versus split based reference`() {
        val bean = ManagementFactory.getThreadMXBean() as ThreadMXBean
        val tid = Thread.currentThread().threadId()
        val rounds = 200_000
        val pairs = filters.size * topics.size
        val totalOps = rounds * pairs

        // 预热：让两侧都进入 JIT 编译
        var warm = 0
        for (i in 0 until 20_000) {
            for (f in filters) for (t in topics) { if (referenceMatches(f, t)) warm++ }
            for (f in filters) for (t in topics) { if (TopicMatcher.matches(f, t)) warm++ }
        }
        assertEquals(0, warm % 1) // 保持 warm 被使用

        // --- 旧实现（split）---
        val allocOldBefore = bean.getThreadAllocatedBytes(tid)
        val timeOldBefore = System.nanoTime()
        var accOld = 0
        for (i in 0 until rounds) {
            for (f in filters) {
                for (t in topics) {
                    if (referenceMatches(f, t)) accOld++
                }
            }
        }
        val timeOld = System.nanoTime() - timeOldBefore
        val allocOld = bean.getThreadAllocatedBytes(tid) - allocOldBefore

        // --- 新实现（零分配）---
        val allocNewBefore = bean.getThreadAllocatedBytes(tid)
        val timeNewBefore = System.nanoTime()
        var accNew = 0
        for (i in 0 until rounds) {
            for (f in filters) {
                for (t in topics) {
                    if (TopicMatcher.matches(f, t)) accNew++
                }
            }
        }
        val timeNew = System.nanoTime() - timeNewBefore
        val allocNew = bean.getThreadAllocatedBytes(tid) - allocNewBefore

        // 语义必须完全一致
        assertEquals(accOld, accNew, "zero alloc matcher must be semantically identical")

        val oldNsPerOp = timeOld.toDouble() / totalOps
        val newNsPerOp = timeNew.toDouble() / totalOps
        val oldBytesPerOp = allocOld.toDouble() / totalOps
        val newBytesPerOp = allocNew.toDouble() / totalOps

        println(
            "[PERF] TopicMatcher A/B ops=$totalOps " +
                "old=${"%.1f".format(oldNsPerOp)}ns/op alloc=${"%.1f".format(oldBytesPerOp)}B/op " +
                "new=${"%.1f".format(newNsPerOp)}ns/op alloc=${"%.1f".format(newBytesPerOp)}B/op " +
                "speedup=${"%.2f".format(oldNsPerOp / newNsPerOp)}x " +
                "allocSaved=${"%.1f".format(oldBytesPerOp - newBytesPerOp)}B/op"
        )
    }
}
