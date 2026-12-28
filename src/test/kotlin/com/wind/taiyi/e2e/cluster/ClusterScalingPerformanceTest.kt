package com.wind.taiyi.e2e.cluster

import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttClient
import io.vertx.mqtt.MqttClientOptions
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import java.util.concurrent.atomic.AtomicLong

/**
 * 集群吞吐扩展性基准：扫描并发度与发布端分布，寻找集群吞吐饱和点。
 *
 * 关键点：发布端分布方式决定测到什么。
 * - 全部连 node1：测的是"单节点入口 + 跨节点转发"，受 node1 单机入口限制
 * - 分散到 3 节点：测的是集群聚合入口能力
 *
 * 方法学：多发布端并发 + 滑动窗口流水线；压测前用探测消息确认订阅已就绪。
 */
@Tag("cluster-e2e")
class ClusterScalingPerformanceTest {

    companion object {
        private val NODE_PORTS = listOf(18831, 18832, 18833)
        private const val HOST = "localhost"

        private lateinit var vertx: Vertx

        @BeforeAll
        @JvmStatic
        fun setupVertx() {
            vertx = Vertx.vertx()
        }

        @AfterAll
        @JvmStatic
        fun teardownVertx() {
            runCatching { vertx.close() }
        }
    }

    private fun createClient(clientId: String): MqttClient =
        MqttClient.create(vertx, MqttClientOptions().apply {
            setClientId(clientId)
            setAutoKeepAlive(true)
            setMaxInflightQueue(20_000)
        })

    private suspend fun connect(client: MqttClient, port: Int) {
        client.connect(port, HOST).coAwait()
    }

    @Test
    @DisplayName("扩展性: 扫描发布端并发度与分布方式")
    fun `measure cluster throughput scaling`() = runBlocking {
        val subscriberCount = 6
        val messagesPerPublisher = 2_000
        val windowSize = 200
        val baseTopic = "cluster/scale/test"

        println("[SCALE] === 集群吞吐扩展性扫描 ===")
        println("[SCALE] 订阅端数: $subscriberCount, 每发布端消息数: $messagesPerPublisher, 窗口: $windowSize")

        // 订阅端分散到 3 个节点（先只连接；订阅在每轮按轮次 topic 建立，避免跨轮次退订/重订的集群同步延迟）
        val subscribers = (1..subscriberCount).map { i ->
            createClient("scale-sub-$i").also {
                connect(it, NODE_PORTS[(i - 1) % NODE_PORTS.size])
            }
        }
        val received = AtomicLong()
        subscribers.forEach { it.publishHandler { received.incrementAndGet() } }
        delay(1500)

        // 配置矩阵：并发度 x 分布方式
        // nodeSelector: 发布端序号 -> 节点索引（0 起始）
        val configs: List<Triple<Int, String, (Int) -> Int>> = listOf(
            Triple(10, "全连 node1", { _ -> 0 }),
            Triple(20, "全连 node1", { _ -> 0 }),
            Triple(40, "全连 node1", { _ -> 0 }),
            Triple(20, "分散 3 节点", { i -> i }),
            Triple(40, "分散 3 节点", { i -> i })
        )

        val rows = mutableListOf<String>()

        for ((round, config) in configs.withIndex()) {
          try {
            val (publisherCount, distribution, nodeSelector) = config
            // 每轮使用独立 topic，避免上一轮退订/重订的集群同步延迟影响本轮
            val topic = "$baseTopic/r$round"
            val publishers = (1..publisherCount).map { i ->
                createClient("scale-pub-r$round-p$i").also {
                    connect(it, NODE_PORTS[nodeSelector(i - 1) % NODE_PORTS.size])
                }
            }
            subscribers.forEach { it.subscribe(topic, 1).coAwait() }

            // 预热确认订阅就绪
            val probeTopic = "cluster/scale/probe/r$round"
            subscribers.forEach { it.subscribe(probeTopic, 1).coAwait() }
            delay(800)
            val probeCount = 30
            repeat(probeCount) {
                publishers.first().publish(probeTopic, Buffer.buffer("p"), MqttQoS.AT_LEAST_ONCE, false, false).coAwait()
            }
            val readyDeadline = System.currentTimeMillis() + 30_000
            while (received.get() < probeCount * subscriberCount && System.currentTimeMillis() < readyDeadline) {
                delay(200)
            }
            received.set(0)

            val totalMessages = publisherCount * messagesPerPublisher
            val payload = Buffer.buffer("x".repeat(128))

            val start = System.nanoTime()
            coroutineScope {
                publishers.map { client ->
                    async {
                        val pending = kotlin.collections.ArrayDeque<Future<Int>>()
                        var sent = 0
                        while (sent < messagesPerPublisher) {
                            while (pending.size < windowSize && sent < messagesPerPublisher) {
                                pending.addLast(
                                    client.publish(topic, payload, MqttQoS.AT_LEAST_ONCE, false, false)
                                )
                                sent++
                            }
                            pending.removeFirst().coAwait()
                        }
                        while (pending.isNotEmpty()) {
                            pending.removeFirst().coAwait()
                        }
                    }
                }.forEach { it.await() }
            }
            val publishElapsed = System.nanoTime() - start

            // 等待投递完成
            val expected = totalMessages.toLong() * subscriberCount
            val deadline = System.currentTimeMillis() + 60_000
            var last = -1L
            var stable = 0
            while (System.currentTimeMillis() < deadline) {
                delay(500)
                val cur = received.get()
                if (cur >= expected) break
                if (cur == last) {
                    stable++
                    if (stable >= 6) break
                } else {
                    stable = 0
                    last = cur
                }
            }
            val totalElapsed = System.nanoTime() - start

            val publishTps = (totalMessages * 1_000_000_000.0 / publishElapsed).toLong()
            val deliveryTps = (received.get() * 1_000_000_000.0 / totalElapsed).toLong()

            val rate = received.get() * 100.0 / expected
            println(
                "[SCALE] 发布端=$publisherCount 分布=$distribution 发布吞吐=${publishTps} msg/s " +
                    "投递吞吐=${deliveryTps} msg/s 实收=${received.get()}/$expected (${"%.2f".format(rate)}%)"
            )
            rows.add(
                "$publisherCount\t$distribution\t$publishTps\t$deliveryTps\t${"%.2f".format(rate)}%"
            )

            // 不退订主 topic：集群模式下退订与重新订阅都需时间在各节点间同步，
            // 退订后若直接开始下一轮，消息会因无订阅者而无法路由（实测送达率跌至 0.07%）
            publishers.forEach { runCatching { it.disconnect().coAwait() } }
            delay(500)
          } catch (e: Throwable) {
            println("[SCALE] round=$round 失败: ${e.javaClass.simpleName}: ${e.message}")
            throw e
          }
        }

        println("[SCALE] === 汇总（发布端数 / 分布 / 发布吞吐 / 投递吞吐 / 送达率）===")
        rows.forEach { println("[SCALE] $it") }

        assertTrue(rows.isNotEmpty(), "扩展性扫描应至少产生一行结果")
    }
}






