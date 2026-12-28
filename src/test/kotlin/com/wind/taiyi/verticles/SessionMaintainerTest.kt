package com.wind.taiyi.verticles

import io.vertx.core.Vertx
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import org.mockito.Mock
import org.mockito.MockitoAnnotations
import org.mockito.kotlin.*
import com.wind.taiyi.common.*
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionMaintenance
import com.wind.taiyi.storage.SessionMaintenanceResult
import com.wind.taiyi.support.InMemoryRetainedMessageStorage
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import io.netty.handler.codec.mqtt.MqttQoS
import kotlin.test.assertTrue

@ExtendWith(VertxExtension::class)
class SessionMaintainerTest {

    private lateinit var vertx: Vertx

    @Mock
    private lateinit var clientManager: ClientManager

    @Mock
    private lateinit var mockClient: MqttClient

    @Mock
    private lateinit var mockInflightMessage: InflightMessage

    @Mock
    private lateinit var storageManager: com.wind.taiyi.storage.StorageManager

    @Mock
    private lateinit var ownedSessionStorage: OwnedSessionStorage

    @Mock
    private lateinit var maintenance: SessionMaintenance

    private lateinit var sessionMaintainer: SessionMaintainVerticle

    @BeforeEach
    fun setUp(vertx: Vertx, testContext: VertxTestContext) {
        MockitoAnnotations.openMocks(this)
        this.vertx = vertx
        whenever(storageManager.ownedSessionStorage).thenReturn(ownedSessionStorage)
        whenever(storageManager.retainedMessageStorage).thenReturn(InMemoryRetainedMessageStorage())
        whenever(ownedSessionStorage.openMaintenance()).thenReturn(maintenance)
        whenever(maintenance.step(any(), any(), any())).thenReturn(SessionMaintenanceResult(0, 0, 0, 0, 0, 0))
        // 依赖通过构造函数注入，避免读写 Application 全局 lateinit 状态
        this.sessionMaintainer = SessionMaintainVerticle(clientManager, storageManager, "node")
        // 维护任务每轮都会遍历客户端；mock 默认返回 null 会 NPE
        whenever(clientManager.getClients()).thenReturn(emptyList())
        whenever(mockClient.expireInflight(any())).thenReturn(io.vertx.core.Future.succeededFuture(true))
        whenever(mockClient.replayInflight(any())).thenReturn(io.vertx.core.Future.succeededFuture(2))
        testContext.completeNow()
    }

    /** 构造一个真实的 MQTT PUBLISH 报文，供重发路径读取 topic/retain/properties */
    private fun testPublishMessage(): io.vertx.mqtt.messages.MqttPublishMessage =
        io.vertx.mqtt.messages.impl.MqttPublishMessageImpl(
            2,
            MqttQoS.AT_LEAST_ONCE,
            false,
            false,
            "test/topic",
            io.vertx.core.buffer.Buffer.buffer("payload"),
            io.netty.handler.codec.mqtt.MqttProperties.NO_PROPERTIES
        )

    @Test
    fun `test verticle lifecycle`(testContext: VertxTestContext) {
        runBlocking {
            try {
                // 测试启动
                val deploymentId = vertx.deployVerticle(sessionMaintainer).coAwait()
                testContext.verify {
                    assertTrue(deploymentId.isNotEmpty())
                }

                // 测试停止
                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test maintenance task with no clients`(testContext: VertxTestContext) {
        runBlocking {
            try {
                // 模拟空客户端列表
                whenever(clientManager.getClients()).thenReturn(emptyList())

                val deploymentId = vertx.deployVerticle(sessionMaintainer).coAwait()

                // 等待一个维护周期
                delay(TimeConstant.RETRY_TASK_INTERVAL.toLong() + 100)

                // 验证没有异常抛出
                testContext.verify {
                    verify(clientManager, atLeastOnce()).getClients()
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test inflight message expiration`(testContext: VertxTestContext) {
        runBlocking {
            try {
                // 准备有过期飞行消息的客户端
                whenever(mockClient.clientId).thenReturn("test-client")
                whenever(mockClient.isConnected()).thenReturn(true)
                whenever(mockInflightMessage.messageId).thenReturn(1)
                whenever(mockInflightMessage.isMessageExpired()).thenReturn(true)
                whenever(mockClient.getInflightMessages()).thenReturn(listOf(mockInflightMessage))
                whenever(clientManager.getClients()).thenReturn(listOf(mockClient))

                val deploymentId = vertx.deployVerticle(sessionMaintainer).coAwait()

                // 等待维护周期
                delay(TimeConstant.RETRY_TASK_INTERVAL.toLong() + 100)

                testContext.verify {
                  verify(mockClient).expireInflight(1)
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test message retry logic`(testContext: VertxTestContext) {
        runBlocking {
            try {
                // 准备需要重试的消息
                val currentTime = System.currentTimeMillis()
                val oldSendTime = currentTime - TimeConstant.INFLIGHT_MESSAGE_TIMEOUT - 1000

                whenever(mockClient.clientId).thenReturn("test-client")
                whenever(mockClient.isConnected()).thenReturn(true)
                whenever(mockInflightMessage.messageId).thenReturn(2)
                whenever(mockInflightMessage.isMessageExpired()).thenReturn(false)
                whenever(mockInflightMessage.lastSendAt).thenReturn(oldSendTime)
                whenever(mockInflightMessage.status).thenReturn(InflightStatus.PENDING)
                whenever(mockInflightMessage.retryCount).thenReturn(1)
                whenever(mockInflightMessage.effectiveQos).thenReturn(MqttQoS.AT_LEAST_ONCE)
                whenever(mockInflightMessage.actualTopic).thenReturn("test/topic")
                whenever(mockInflightMessage.message).thenReturn(testPublishMessage())
                whenever(mockClient.getInflightMessages()).thenReturn(listOf(mockInflightMessage))
                whenever(clientManager.getClients()).thenReturn(listOf(mockClient))

                val deploymentId = vertx.deployVerticle(sessionMaintainer).coAwait()

                // 等待维护周期
                delay(TimeConstant.RETRY_TASK_INTERVAL.toLong() + 100)

                testContext.verify {
                    verify(mockClient).replayInflight(mockInflightMessage)
                    verify(mockInflightMessage, never()).retryCount = any()
                    verify(mockInflightMessage, never()).lastSendAt = any()
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test max retry count exceeded`(testContext: VertxTestContext) {
        runBlocking {
            try {
                // 准备超过最大重试次数的消息
                val currentTime = System.currentTimeMillis()
                val oldSendTime = currentTime - TimeConstant.INFLIGHT_MESSAGE_TIMEOUT - 1000

                whenever(mockClient.clientId).thenReturn("test-client")
                whenever(mockClient.isConnected()).thenReturn(true)
                whenever(mockInflightMessage.messageId).thenReturn(3)
                whenever(mockInflightMessage.isMessageExpired()).thenReturn(false)
                whenever(mockInflightMessage.lastSendAt).thenReturn(oldSendTime)
                whenever(mockInflightMessage.status).thenReturn(InflightStatus.PENDING)
                whenever(mockInflightMessage.retryCount).thenReturn(TimeConstant.MAX_RETRY_COUNT)
                whenever(mockClient.getInflightMessages()).thenReturn(listOf(mockInflightMessage))
                whenever(clientManager.getClients()).thenReturn(listOf(mockClient))

                val deploymentId = vertx.deployVerticle(sessionMaintainer).coAwait()

                // 等待维护周期
                delay(TimeConstant.RETRY_TASK_INTERVAL.toLong() + 100)

                testContext.verify {
                    verify(mockClient).expireInflight(3)
                    verify(mockInflightMessage, never()).status = any()
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test connected client with no inflight messages`(testContext: VertxTestContext) {
        runBlocking {
            try {
                // 准备连接但无飞行消息的客户端
                whenever(mockClient.clientId).thenReturn("connected-client")
                whenever(mockClient.isConnected()).thenReturn(true)
                whenever(mockClient.getInflightMessages()).thenReturn(emptyList())
                whenever(clientManager.getClients()).thenReturn(listOf(mockClient))

                val deploymentId = vertx.deployVerticle(sessionMaintainer).coAwait()

                // 等待维护周期
                delay(TimeConstant.RETRY_TASK_INTERVAL.toLong() + 100)

                testContext.verify {
                    // 验证没有调用移除或重试方法
                    verify(mockClient, never()).expireInflight(any())
                    verify(mockClient, never()).replayInflight(any())
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }
}
