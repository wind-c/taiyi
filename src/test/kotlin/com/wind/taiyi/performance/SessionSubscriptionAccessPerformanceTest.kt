package com.wind.taiyi.performance

import com.sun.management.ThreadMXBean
import com.wind.taiyi.common.ClientSession
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.mqtt.MqttTopicSubscription
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.lang.management.ManagementFactory
import java.util.concurrent.ConcurrentHashMap

/**
 * 会话订阅表访问路径的同 JVM A/B 基准。
 *
 * 对比两件事：
 * 1. 遍历订阅表（跨节点分发热路径）：旧实现 `values.toList()` 拷贝 vs 新实现直接遍历视图
 * 2. 按过滤器查找（本地分发热路径）：HashMap vs ConcurrentHashMap
 *
 * 两种变体在同一个 JVM 内共存（`ClientSession` 的容器可注入），
 * 避免"切换文件 → 测到旧版却以为测新版"的风险。
 * 多轮交替测量取中位数，消除"谁先测谁占优"的偏差。
 */
class SessionSubscriptionAccessPerformanceTest {

    private class TestSubscription(
        private val filter: String,
        private val qos: MqttQoS
    ) : MqttTopicSubscription {
        override fun topicName(): String = filter
        override fun qualityOfService(): MqttQoS = qos
        override fun subscriptionOption(): MqttSubscriptionOption? = null
    }

    private data class Sample(val nsPerOp: Double, val bytesPerOp: Double)

    /** 基准结果的消费点：避免 JIT 把"结果未使用"的循环整体消除 */
    private var sink: Long = 0

    private val filters = listOf(
        "sensor/room1/temp",
        "sensor/room2/temp",
        "sensor/+/temperature",
        "sensor/#",
        "device/+/status"
    )

    private fun buildSession(concurrent: Boolean): ClientSession {
        val subs: MutableMap<String, MqttTopicSubscription> =
            if (concurrent) ConcurrentHashMap() else HashMap()
        filters.forEach { subs[it] = TestSubscription(it, MqttQoS.AT_LEAST_ONCE) }

        val sids: MutableMap<String, Int> = if (concurrent) ConcurrentHashMap() else HashMap()
        filters.forEachIndexed { i, f -> sids[f] = i + 1 }

        return ClientSession(subscriptions = subs, subscriptionIds = sids)
    }

    /** 旧实现：values.toList() 拷贝后遍历 */
    private fun iterateWithCopy(session: ClientSession): Int {
        var n = 0
        for (s in session.subscriptions.values.toList()) {
            if (s.topicName().isNotEmpty()) n++
        }
        return n
    }

    /** 新实现：直接遍历视图 */
    private fun iterateView(session: ClientSession): Int {
        var n = 0
        for (s in session.subscriptions.values) {
            if (s.topicName().isNotEmpty()) n++
        }
        return n
    }

    /** 本地分发热路径：每个匹配过滤器一次 QoS 查找 + 一次订阅标识查找 */
    private fun lookupAll(session: ClientSession): Int {
        var n = 0
        for (f in filters) {
            if (session.subscriptions[f] != null) n++
            if (session.subscriptionIds[f] != null) n++
        }
        return n
    }

    private inline fun bench(bean: ThreadMXBean, tid: Long, ops: Int, block: () -> Int): Sample {
        val allocBefore = bean.getThreadAllocatedBytes(tid)
        val timeBefore = System.nanoTime()
        var acc = 0
        repeat(ops) { acc += block() }
        val ns = System.nanoTime() - timeBefore
        val bytes = bean.getThreadAllocatedBytes(tid) - allocBefore
        sink += acc.toLong()
        return Sample(ns.toDouble() / ops, bytes.toDouble() / ops)
    }

    private fun median(values: List<Double>): Double = values.sorted()[values.size / 2]

    @Test
    fun `report session subscription access old versus new`() {
        val bean = ManagementFactory.getThreadMXBean() as ThreadMXBean
        val tid = Thread.currentThread().threadId()

        val hashSession = buildSession(concurrent = false)
        val concurrentSession = buildSession(concurrent = true)
        val ops = 500_000

        // 预热两个变体
        repeat(100_000) {
            sink += iterateWithCopy(hashSession).toLong()
            sink += iterateView(concurrentSession).toLong()
            sink += lookupAll(hashSession).toLong()
            sink += lookupAll(concurrentSession).toLong()
        }

        val copyNs = mutableListOf<Double>()
        val copyB = mutableListOf<Double>()
        val viewNs = mutableListOf<Double>()
        val viewB = mutableListOf<Double>()
        val hashNs = mutableListOf<Double>()
        val chmNs = mutableListOf<Double>()

        repeat(7) { round ->
            val copyFirst = round % 2 == 0
            if (copyFirst) {
                bench(bean, tid, ops) { iterateWithCopy(hashSession) }
                    .also { copyNs += it.nsPerOp; copyB += it.bytesPerOp }
                bench(bean, tid, ops) { iterateView(concurrentSession) }
                    .also { viewNs += it.nsPerOp; viewB += it.bytesPerOp }
            } else {
                bench(bean, tid, ops) { iterateView(concurrentSession) }
                    .also { viewNs += it.nsPerOp; viewB += it.bytesPerOp }
                bench(bean, tid, ops) { iterateWithCopy(hashSession) }
                    .also { copyNs += it.nsPerOp; copyB += it.bytesPerOp }
            }
            if (copyFirst) {
                bench(bean, tid, ops) { lookupAll(hashSession) }.also { hashNs += it.nsPerOp }
                bench(bean, tid, ops) { lookupAll(concurrentSession) }.also { chmNs += it.nsPerOp }
            } else {
                bench(bean, tid, ops) { lookupAll(concurrentSession) }.also { chmNs += it.nsPerOp }
                bench(bean, tid, ops) { lookupAll(hashSession) }.also { hashNs += it.nsPerOp }
            }

            println(
                "[PERF] session-subs round=$round " +
                    "copy=${"%.1f".format(copyNs.last())}ns/${"%.0f".format(copyB.last())}B " +
                    "view=${"%.1f".format(viewNs.last())}ns/${"%.0f".format(viewB.last())}B " +
                    "lookupHashMap=${"%.1f".format(hashNs.last())}ns lookupCHM=${"%.1f".format(chmNs.last())}ns"
            )
        }

        assertEquals(iterateWithCopy(hashSession), iterateView(concurrentSession))
        assertEquals(lookupAll(hashSession), lookupAll(concurrentSession))
        assertTrue(sink > 0, "基准结果必须被消费，避免死代码消除")

        val cNs = median(copyNs)
        val vNs = median(viewNs)
        val cB = median(copyB)
        val vB = median(viewB)
        val hNs = median(hashNs)
        val mNs = median(chmNs)

        println(
            "[PERF] session-subs MEDIAN ops=$ops subs=${filters.size} " +
                "iterateCopy=${"%.1f".format(cNs)}ns/op ${"%.0f".format(cB)}B/op " +
                "iterateView=${"%.1f".format(vNs)}ns/op ${"%.0f".format(vB)}B/op " +
                "iterSpeedup=${"%.2f".format(cNs / vNs)}x allocSaved=${"%.0f".format(cB - vB)}B/op " +
                "lookupHashMap=${"%.1f".format(hNs)}ns/10ops lookupCHM=${"%.1f".format(mNs)}ns/10ops " +
                "lookupDelta=${"%.2f".format(mNs / hNs)}x"
        )
    }
}
