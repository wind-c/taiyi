package com.wind.taiyi.common

import com.wind.taiyi.utils.NoOpRateLimiter
import io.vertx.core.Vertx
import io.vertx.mqtt.MqttEndpoint
import io.netty.handler.codec.mqtt.MqttQoS
import io.netty.handler.codec.mqtt.MqttSubscriptionOption
import io.vertx.mqtt.MqttTopicSubscription
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/**
 * 会话订阅表的并发语义测试。
 *
 * 背景：会话表（subscriptions / subscriptionIds / topicAlias）是**跨线程**访问的：
 * - 写：连接自己的 event loop（SUBSCRIBE/UNSUBSCRIBE）
 * - 写：SessionMaintainVerticle 在会话恢复时 putAll（维护 verticle 线程）
 * - 读：分发路径（其他连接的 event loop）按过滤器查询 QoS 与订阅标识
 *
 * 用普通 HashMap 时，这种"一边写一边遍历"会导致
 * ConcurrentModificationException，且没有 happens-before 保证，
 * 读线程可能长期看不到新写入的订阅。
 */
class ClientSessionConcurrencyTest {

    private lateinit var vertx: Vertx

    @BeforeEach
    fun setUp() {
        vertx = Vertx.vertx()
    }

    @AfterEach
    fun tearDown() {
        vertx.close()
    }

    private fun newClient(clientId: String = "test-client"): MqttClient {
        val endpoint = mock<MqttEndpoint>()
        whenever(endpoint.clientIdentifier()).thenReturn(clientId)
        whenever(endpoint.protocolVersion()).thenReturn(5)
        whenever(endpoint.isCleanSession).thenReturn(true)
        return MqttClient(endpoint, vertx, NoOpRateLimiter())
    }

    /**
     * Vert.x 5 的 MqttTopicSubscription 是接口，这里给一个最小实现，
     * 避免测试依赖内部实现类。
     */
    private class TestSubscription(
        private val filter: String,
        private val qos: MqttQoS
    ) : MqttTopicSubscription {
        override fun topicName(): String = filter
        override fun qualityOfService(): MqttQoS = qos
        override fun subscriptionOption(): MqttSubscriptionOption? = null
    }

    private fun sub(filter: String, qos: MqttQoS = MqttQoS.AT_MOST_ONCE): MqttTopicSubscription =
        TestSubscription(filter, qos)

    @Test
    fun `getSubscriptions returns a live view instead of a snapshot copy`() {
        val client = newClient()
        client.addSubscription(sub("sensor/+/temp"))

        val view = client.getSubscriptions()
        assertEquals(1, view.size)

        // 视图语义：拿到集合之后新增的订阅也必须可见
        // （旧实现返回 toList() 拷贝，这里会失败 —— 而拷贝正是热路径上每条消息的额外分配）
        client.addSubscription(sub("device/#"))

        assertTrue(
            view.any { it.topicName() == "device/#" },
            "getSubscriptions() 应返回实时视图，而不是某一时刻的拷贝"
        )
    }

    @Test
    fun `concurrent subscribe unsubscribe and iteration do not throw`() {
        val client = newClient()
        repeat(64) { client.addSubscription(sub("topic/$it")) }

        val failure = AtomicReference<Throwable>()
        val stop = AtomicBoolean(false)
        val started = CountDownLatch(1)

        // 读线程：模拟分发路径反复遍历订阅表
        val readers = (1..3).map { id ->
            Thread {
                started.await()
                try {
                    while (!stop.get()) {
                        for (s in client.getSubscriptions()) {
                            s.topicName()
                        }
                    }
                } catch (t: Throwable) {
                    failure.compareAndSet(null, t)
                }
            }.apply {
                name = "subscription-reader-$id"
                isDaemon = true
                start()
            }
        }

        started.countDown()

        // 写线程：模拟 SUBSCRIBE / UNSUBSCRIBE 与订阅标识写入
        val writer = Thread {
            try {
                for (i in 0 until 30_000) {
                    client.addSubscription(sub("concurrent/$i"))
                    client.addSubscriptionId("concurrent/$i", i + 1)
                    client.removeSubscription("concurrent/${i - 16}")
                }
            } catch (t: Throwable) {
                failure.compareAndSet(null, t)
            }
        }.apply {
            name = "subscription-writer"
            isDaemon = true
            start()
        }

        writer.join(30_000)
        stop.set(true)
        readers.forEach { it.join(5_000) }

        assertNull(failure.get(), "并发读写订阅表不应抛异常: ${failure.get()}")
        assertTrue(client.getSubscriptionCount() > 0, "写入后应仍有订阅")
    }
}
