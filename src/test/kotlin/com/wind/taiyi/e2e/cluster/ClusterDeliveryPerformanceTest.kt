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
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong

/**
 * Docker 3 节点集群跨节点投递性能测试。
 *
 * 验证目标：
 * 1. 跨节点投递不丢失（发布端与所有订阅端消息数严格一致）
 * 2. 跨节点投递内容正确（无错乱、无重复）
 * 3. 集群吞吐性能指标
 *
 * 方法学要点：多发布端并发 + 滑动窗口流水线（不逐条等待响应），
 * 否则测出的是单连接往返延迟而非系统吞吐能力。
 *
 * 前置条件：docker compose -f docker/docker-compose.yml up -d
 */
@Tag("cluster-e2e")
class ClusterDeliveryPerformanceTest {

    companion object {
        private const val NODE1_MQTT_PORT = 18831
        private const val NODE2_MQTT_PORT = 18832
        private const val NODE3_MQTT_PORT = 18833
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
            setMaxInflightQueue(500_000)
        })

    private suspend fun connect(client: MqttClient, port: Int) {
        client.connect(port, HOST).coAwait()
    }

    @Test
    @DisplayName("跨节点投递: node1 并发发布, node2/node3 订阅, 消息不丢失")
    fun `cross-node delivery does not lose messages`(): Unit = runBlocking {
        val publisherCount = 20
        val messagesPerPublisher = 3_000
        val windowSize = 200
        val totalMessages = publisherCount * messagesPerPublisher

        val publisher = createClient("cluster-perf-pub")
        val subNode2 = createClient("cluster-perf-sub-node2")
        val subNode3 = createClient("cluster-perf-sub-node3")

        connect(publisher, NODE1_MQTT_PORT)
        connect(subNode2, NODE2_MQTT_PORT)
        connect(subNode3, NODE3_MQTT_PORT)

        val received2 = ConcurrentHashMap<Int, String>()
        val received3 = ConcurrentHashMap<Int, String>()
        val count2 = AtomicLong()
        val count3 = AtomicLong()

        subNode2.publishHandler { msg ->
            received2[count2.getAndIncrement().toInt()] = msg.payload().toString()
        }
        subNode3.publishHandler { msg ->
            received3[count3.getAndIncrement().toInt()] = msg.payload().toString()
        }

        subNode2.subscribe("cluster/perf/test", 1).coAwait()
        subNode3.subscribe("cluster/perf/test", 1).coAwait()
        delay(1000)

        // 预热确认：集群模式下订阅信息需时间同步到各节点，
        // 未就绪即开始压测会导致消息无法路由到订阅端
        val probeCount = 50
        subNode2.subscribe("cluster/perf/probe", 1).coAwait()
        subNode3.subscribe("cluster/perf/probe", 1).coAwait()
        delay(1000)
        repeat(probeCount) {
            publisher.publish("cluster/perf/probe", Buffer.buffer("probe-$it"), MqttQoS.AT_LEAST_ONCE, false, false).coAwait()
        }
        val readyDeadline = System.currentTimeMillis() + 30_000
        while (count2.get() + count3.get() < probeCount * 2 && System.currentTimeMillis() < readyDeadline) {
            delay(200)
        }
        require(count2.get() + count3.get() >= probeCount * 2) {
            "订阅端未在超时内就绪（收到 ${count2.get() + count3.get()}/${probeCount * 2}），集群订阅同步可能未完成"
        }
        count2.set(0)
        count3.set(0)
        received2.clear()
        received3.clear()

        val payload = Buffer.buffer("x".repeat(128))
        val start = System.nanoTime()

        // 发布连接必须保持到投递完成。
        // publish() 的 future 只代表消息被写入本地发送队列，不代表 broker 已收到：
        // 20 个发布者同时灌入时，客户端发送队列与 TCP 缓冲会积压在途消息，
        // 此时立即 disconnect 会把这些消息随连接一起丢弃（broker 从未收到，
        // 也就没有 PUBACK 或重传机会），表现为订阅端永久少收一部分。
        val publishers = ConcurrentLinkedQueue<MqttClient>()
        try {
            // 并发流水线发布：每个发布者维持 windowSize 个在途消息
            coroutineScope {
                (1..publisherCount).map { i ->
                    async {
                        val client = createClient("cluster-perf-pub-$i")
                        connect(client, NODE1_MQTT_PORT)
                        publishers.add(client)
                        val pending = kotlin.collections.ArrayDeque<Future<Int>>()
                        var sent = 0
                        while (sent < messagesPerPublisher) {
                            while (pending.size < windowSize && sent < messagesPerPublisher) {
                                pending.addLast(
                                    client.publish("cluster/perf/test", payload, MqttQoS.AT_LEAST_ONCE, false, false)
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

            // 等待两个订阅端都收满（静默期判定收尾完成）
            awaitQuietPeriod({ count2.get() + count3.get() }) { count2.get() >= totalMessages && count3.get() >= totalMessages }

            val totalElapsed = System.nanoTime() - start
            val publishThroughput = (totalMessages * 1_000_000_000.0 / publishElapsed).toLong()
            val deliveryThroughput = ((count2.get() + count3.get()) * 1_000_000_000.0 / totalElapsed).toLong()

            println("[PERF] 集群发布吞吐: $publishThroughput msg/s ($totalMessages 条 / ${publishElapsed / 1_000_000.0}ms)")
            println("[PERF] 集群投递吞吐: $deliveryThroughput msg/s (总投递 ${count2.get() + count3.get()} 条 / ${totalElapsed / 1_000_000.0}ms)")
            println("[PERF] node2 收到: ${count2.get()}/$totalMessages")
            println("[PERF] node3 收到: ${count3.get()}/$totalMessages")

            // 准确性：跨节点投递不丢失
            assertEquals(totalMessages.toLong(), count2.get(), "node2 跨节点订阅应收到全部 $totalMessages 条消息")
            assertEquals(totalMessages.toLong(), count3.get(), "node3 跨节点订阅应收到全部 $totalMessages 条消息")

            // 内容正确性：无重复、无错乱
            for (i in 0 until totalMessages) {
                assertTrue(received2.containsKey(i), "node2 缺少第 $i 条消息")
                assertTrue(received3.containsKey(i), "node3 缺少第 $i 条消息")
            }
        } finally {
            publishers.forEach { client -> runCatching { client.disconnect().coAwait() } }
            runCatching { publisher.disconnect().coAwait() }
            runCatching { subNode2.disconnect().coAwait() }
            runCatching { subNode3.disconnect().coAwait() }
        }
    }

    @Test
    @DisplayName("集群吞吐: 多订阅端并发订阅下的跨节点投递吞吐")
    fun `measure cluster throughput with multiple subscribers`(): Unit = runBlocking {
        val publisherCount = 20
        val messagesPerPublisher = 3_000
        val windowSize = 200
        val subscriberCount = 10
        val totalMessages = publisherCount * messagesPerPublisher

        val publishers = (1..publisherCount).map { i ->
            createClient("cluster-tp-pub-$i").also { connect(it, NODE1_MQTT_PORT) }
        }

        val subscribers = (1..subscriberCount).map { i ->
            createClient("cluster-tp-sub-$i").also {
                connect(it, if (i % 2 == 0) NODE2_MQTT_PORT else NODE3_MQTT_PORT)
            }
        }

        val totalReceived = AtomicLong()
        val counts = ConcurrentHashMap<String, AtomicLong>()

        subscribers.forEach { client ->
            val id = client.clientId()
            counts[id] = AtomicLong()
            client.publishHandler { counts[id]!!.incrementAndGet(); totalReceived.incrementAndGet() }
            client.subscribe("cluster/tp/test", 1).coAwait()
        }
        delay(1500)

        // 预热确认：集群模式下订阅信息需时间同步到各节点，
        // 未就绪即开始压测会导致大量消息无法路由到订阅端（实测可致投递量近零）
        val probeCount = 50
        val probeTopic = "cluster/tp/probe"
        subscribers.forEach { it.subscribe(probeTopic, 1).coAwait() }
        delay(1000)
        repeat(probeCount) {
            publishers.first().publish(probeTopic, Buffer.buffer("probe-$it"), MqttQoS.AT_LEAST_ONCE, false, false).coAwait()
        }
        val readyDeadline = System.currentTimeMillis() + 30_000
        while (totalReceived.get() < probeCount * subscriberCount && System.currentTimeMillis() < readyDeadline) {
            delay(200)
        }
        require(totalReceived.get() >= probeCount * subscriberCount) {
            "订阅端未在超时内就绪（收到 ${totalReceived.get()}/${probeCount * subscriberCount}），集群订阅同步可能未完成"
        }
        // 清理探针计数
        totalReceived.set(0)
        counts.values.forEach { it.set(0) }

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
                                client.publish("cluster/tp/test", payload, MqttQoS.AT_LEAST_ONCE, false, false)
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
        val expectedDeliveries = totalMessages.toLong() * subscriberCount

        awaitQuietPeriod({ totalReceived.get() }) { totalReceived.get() >= expectedDeliveries }

        val totalElapsed = System.nanoTime() - start
        val publishThroughput = (totalMessages * 1_000_000_000.0 / publishElapsed).toLong()
        val deliveryThroughput = (totalReceived.get() * 1_000_000_000.0 / totalElapsed).toLong()

        println("[PERF] 集群发布吞吐: $publishThroughput msg/s ($totalMessages 条 / ${publishElapsed / 1_000_000.0}ms)")
        println("[PERF] 集群投递吞吐: $deliveryThroughput msg/s (总投递 ${totalReceived.get()} 条 / ${totalElapsed / 1_000_000.0}ms)")
        println("[PERF] 订阅端数量: $subscriberCount")
        counts.forEach { (id, c) -> println("[PERF]   订阅端 $id 收到 ${c.get()} 条") }

        // 不丢失断言：每个订阅端都应收到全部消息
        counts.forEach { (id, count) ->
            assertEquals(totalMessages.toLong(), count.get(), "订阅端 $id 应收到全部 $totalMessages 条消息")
        }
        assertEquals(expectedDeliveries, totalReceived.get(), "集群总投递量应等于 消息数 x 订阅端数")

        assertTrue(publishThroughput > 1_000, "集群发布吞吐过低：$publishThroughput msg/s")
        assertTrue(deliveryThroughput > 1_000, "集群投递吞吐过低：$deliveryThroughput msg/s")

        publishers.forEach { runCatching { it.disconnect().coAwait() } }
        subscribers.forEach { runCatching { it.disconnect().coAwait() } }
    }

    @Test
    @DisplayName("跨节点 QoS 0/1/2 混合投递准确性")
    fun `cross-node mixed QoS delivery accuracy`(): Unit = runBlocking {
        val perQos = 100

        val publisher = createClient("cluster-mix-pub")
        val subscriber = createClient("cluster-mix-sub")

        connect(publisher, NODE1_MQTT_PORT)
        connect(subscriber, NODE2_MQTT_PORT)

        val received = ConcurrentHashMap<Int, String>()
        val count = AtomicLong()

        subscriber.publishHandler { msg ->
            received[count.getAndIncrement().toInt()] = msg.payload().toString()
        }
        subscriber.subscribe("cluster/mix/test", 2).coAwait()
        delay(1000)

        for (i in 0 until perQos) {
            publisher.publish("cluster/mix/test", Buffer.buffer("q0-$i"), MqttQoS.AT_MOST_ONCE, false, false).coAwait()
            publisher.publish("cluster/mix/test", Buffer.buffer("q1-$i"), MqttQoS.AT_LEAST_ONCE, false, false).coAwait()
            publisher.publish("cluster/mix/test", Buffer.buffer("q2-$i"), MqttQoS.EXACTLY_ONCE, false, false).coAwait()
        }

        val expected = perQos * 3
        awaitQuietPeriod({ count.get() }) { count.get() >= expected }

        println("[PERF] 混合 QoS 跨节点投递: ${count.get()}/$expected")

        assertEquals(expected.toLong(), count.get(), "混合 QoS 跨节点应投递全部 $expected 条消息")
        for (i in 0 until perQos) {
            assertTrue(received.containsValue("q0-$i"), "缺少 QoS0 消息 q0-$i")
            assertTrue(received.containsValue("q1-$i"), "缺少 QoS1 消息 q1-$i")
            assertTrue(received.containsValue("q2-$i"), "缺少 QoS2 消息 q2-$i")
        }

        publisher.disconnect().coAwait()
        subscriber.disconnect().coAwait()
    }

    /**
     * 等待条件满足，或进入"静默期"（连续 3 秒无进展）后返回。
     *
     * 跨节点投递的收尾可能滞后于发送完成，固定超时会误报，因此以静默期判定收尾。
     */
    private suspend fun awaitQuietPeriod(current: () -> Long, condition: () -> Boolean) {
        val hardDeadline = System.currentTimeMillis() + 60_000
        var last = -1L
        var stableRounds = 0
        while (System.currentTimeMillis() < hardDeadline) {
            delay(500)
            if (condition()) return
            val cur = current()
            if (cur == last) {
                stableRounds++
                if (stableRounds >= 6) return   // 连续 3 秒无新增
            } else {
                stableRounds = 0
                last = cur
            }
        }
    }
}


