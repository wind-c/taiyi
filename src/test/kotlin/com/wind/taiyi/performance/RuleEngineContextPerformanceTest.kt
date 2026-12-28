package com.wind.taiyi.performance

import com.sun.management.ThreadMXBean
import com.wind.taiyi.verticles.ruleengine.MqttPublishEvent
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Test
import java.lang.management.ManagementFactory

/**
 * 规则引擎 SQL 上下文的构造开销：预先解析 payload_json vs 惰性解析。
 *
 * 两者在同一 JVM 内交替测量，噪声相互抵消；分配量用 ThreadMXBean 精确计量。
 */
class RuleEngineContextPerformanceTest {

    private val payload = """{"temp":23.5,"humidity":48.2,"device":{"id":"d-1","room":"r-2"},"tags":["a","b","c"]}"""

    private fun event(): MqttPublishEvent = MqttPublishEvent(
        clientid = "client-1",
        topic = "sensor/temp",
        qos = 1,
        retain = false,
        payloadBytes = payload.toByteArray(),
        node = "node-1"
    )

    /** 改造前：构造上下文时立即解析 payload JSON */
    private fun eagerContext(e: MqttPublishEvent): JsonObject {
        return JsonObject().apply {
            put("clientid", e.clientid)
            put("topic", e.topic)
            put("qos", e.qos)
            put("retain", e.retain)
            put("payload", e.payload)
            put("node", e.node)
            put("timestamp", e.timestamp)
            if (e.payload.isNotBlank()) {
                runCatching { JsonObject(e.payload) }.onSuccess { put("payload_json", it) }
            }
        }
    }

    @Test
    fun `report eager versus lazy sql context construction`() {
        val bean = ManagementFactory.getThreadMXBean() as ThreadMXBean
        val tid = Thread.currentThread().threadId()
        val e = event()
        val rounds = 200_000

        // 预热
        var warm = 0
        for (i in 0 until 20_000) {
            warm += eagerContext(e).getString("clientid")?.length ?: 0
            warm += e.toSqlContext().getString("clientid")?.length ?: 0
        }
        if (warm < 0) throw IllegalStateException("unreachable")

        // 旧实现：立即解析
        val oldAllocBefore = bean.getThreadAllocatedBytes(tid)
        val oldTimeBefore = System.nanoTime()
        var accOld = 0
        for (i in 0 until rounds) {
            accOld += eagerContext(e).getString("clientid")?.length ?: 0
        }
        val oldNs = System.nanoTime() - oldTimeBefore
        val oldBytes = bean.getThreadAllocatedBytes(tid) - oldAllocBefore

        // 新实现：惰性解析（未访问 payload_json，因此不触发解析）
        val newAllocBefore = bean.getThreadAllocatedBytes(tid)
        val newTimeBefore = System.nanoTime()
        var accNew = 0
        for (i in 0 until rounds) {
            accNew += e.toSqlContext().getString("clientid")?.length ?: 0
        }
        val newNs = System.nanoTime() - newTimeBefore
        val newBytes = bean.getThreadAllocatedBytes(tid) - newAllocBefore

        // 触发解析时的成本（规则确实引用 payload_json 的场景）
        val parseAllocBefore = bean.getThreadAllocatedBytes(tid)
        val parseTimeBefore = System.nanoTime()
        var accParse = 0
        for (i in 0 until rounds) {
            accParse += e.toSqlContext().getJsonObject("payload_json")?.size() ?: 0
        }
        val parseNs = System.nanoTime() - parseTimeBefore
        val parseBytes = bean.getThreadAllocatedBytes(tid) - parseAllocBefore

        if (accOld + accNew + accParse < 0) throw IllegalStateException("unreachable")

        println(
            "[PERF] sql-context A/B ops=$rounds " +
                "eager=${"%.0f".format(oldNs.toDouble() / rounds)}ns/op ${"%.0f".format(oldBytes.toDouble() / rounds)}B/op " +
                "lazyUnused=${"%.0f".format(newNs.toDouble() / rounds)}ns/op ${"%.0f".format(newBytes.toDouble() / rounds)}B/op " +
                "lazyUsed=${"%.0f".format(parseNs.toDouble() / rounds)}ns/op ${"%.0f".format(parseBytes.toDouble() / rounds)}B/op"
        )
    }
}

