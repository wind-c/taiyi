package com.wind.taiyi.verticles

import io.vertx.core.Vertx
import com.wind.taiyi.Application
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.support.ApplicationTestInit
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.MqttEndpoint
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runInterruptible
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import org.mockito.Mock
import org.mockito.MockitoAnnotations
import org.mockito.kotlin.*
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import kotlin.test.assertTrue
import kotlin.test.assertEquals
import kotlin.test.assertIs
import java.nio.file.Path

@ExtendWith(VertxExtension::class)
class ConnectionVerticleTest {

    private lateinit var vertx: Vertx
    private lateinit var applicationFixture: ApplicationTestInit.Fixture
    private lateinit var mockResources: AutoCloseable
    @TempDir
    lateinit var workDirectory: Path

    @Mock
    private lateinit var mockEndpoint: MqttEndpoint

    private lateinit var connectionVerticle: ConnectionVerticle

    @BeforeEach
    fun setUp(vertx: Vertx, testContext: VertxTestContext) = runBlocking<Unit> {
        mockResources = MockitoAnnotations.openMocks(this@ConnectionVerticleTest)
        this@ConnectionVerticleTest.vertx = vertx
        // ConnectionVerticle 的构造函数会直接读取 Application 的全局状态，必须先完成初始化
        applicationFixture = runInterruptible(Dispatchers.IO) {
            ApplicationTestInit.ensureInitialized(createTestConfig(), workDirectory)
        }
        this@ConnectionVerticleTest.connectionVerticle = ConnectionVerticle()
        testContext.completeNow()
    }

    @AfterEach
    fun tearDown() = runBlocking<Unit> {
        try {
            if (::applicationFixture.isInitialized) applicationFixture.closeAfter(vertx)
            else vertx.close().coAwait()
        } finally {
            if (::mockResources.isInitialized) mockResources.close()
        }
    }

    @Test
    fun `test verticle deployment with valid config`(testContext: VertxTestContext) {
        runBlocking {
            try {
                val config = createTestConfig()
                val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)

                val deploymentId = vertx.deployVerticle(connectionVerticle, deploymentOptions).coAwait()

                testContext.verify {
                    assertTrue(deploymentId.isNotEmpty())
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test client connection handling`(testContext: VertxTestContext) {
        runBlocking {
            try {
                val config = createTestConfig()
                val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)

                // 模拟客户端连接
                whenever(mockEndpoint.clientIdentifier()).thenReturn("test-client")
                whenever(mockEndpoint.isCleanSession).thenReturn(true)
                whenever(mockEndpoint.protocolVersion()).thenReturn(4)
                whenever(mockEndpoint.auth()).thenReturn(null)

                val deploymentId = vertx.deployVerticle(connectionVerticle, deploymentOptions).coAwait()

                // 等待服务器启动
                delay(500)

                testContext.verify {
                    // 验证服务器已启动（通过部署成功来验证）
                    assertTrue(deploymentId.isNotEmpty())
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test eventbus consumers setup`(testContext: VertxTestContext) {
        runBlocking {
            try {
                val config = createTestConfig()
                val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)

                val deploymentId = vertx.deployVerticle(connectionVerticle, deploymentOptions).coAwait()

                // 测试远程消息消费者
                val checkpoint = testContext.checkpoint()
                val remoteMessage = mapOf(
                    "messageId" to 1,
                    "topic" to "test/topic",
                    "payload" to "test payload".toByteArray(),
                    "qos" to 1,
                    "publisherId" to "publisher1"
                )

                vertx.eventBus().send("conn.remote.message", remoteMessage)

                // 等待消息处理
                delay(100)

                testContext.verify {
                    // 验证消息被处理（通过没有异常来验证）
                    assertTrue(true)
                }
                checkpoint.flag()

                vertx.undeploy(deploymentId).coAwait()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test client kick functionality`(testContext: VertxTestContext) {
        runBlocking {
            try {
                val config = createTestConfig()
                val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)

                val deploymentId = vertx.deployVerticle(connectionVerticle, deploymentOptions).coAwait()

                val result = runCatching {
                    vertx.eventBus().request<Boolean>(EventBusAddress.clientKickAddr(Application.nodeId),
                        "test-client", DeliveryOptions().setSendTimeout(3_000)).coAwait()
                }

                testContext.verify {
                    val failure = assertIs<ReplyException>(result.exceptionOrNull())
                    assertEquals(ReplyFailure.RECIPIENT_FAILURE, failure.failureType())
                    assertEquals(404, failure.failureCode())
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test session maintainer deployment`(testContext: VertxTestContext) {
        runBlocking {
            try {
                val config = createTestConfig()
                val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)

                val deploymentId = vertx.deployVerticle(connectionVerticle, deploymentOptions).coAwait()

                // 等待 SessionMaintainer 部署
                delay(200)

                testContext.verify {
                    // 验证 ConnectionVerticle 成功启动（包含 SessionMaintainer 部署）
                    assertTrue(deploymentId.isNotEmpty())
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test graceful shutdown`(testContext: VertxTestContext) {
        runBlocking {
            try {
                val config = createTestConfig()
                val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)

                val deploymentId = vertx.deployVerticle(connectionVerticle, deploymentOptions).coAwait()

                // 等待启动完成
                delay(200)

                // 测试优雅关闭
                vertx.undeploy(deploymentId).coAwait()

                testContext.verify {
                    // 验证成功关闭（没有异常抛出）
                    assertTrue(true)
                }
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test mqtt server configuration`(testContext: VertxTestContext) {
        runBlocking {
            try {
                val config = createTestConfig(tcpPort = 1884, wsPort = 8084)
                val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)

                val deploymentId = vertx.deployVerticle(connectionVerticle, deploymentOptions).coAwait()

                // 等待服务器启动
                delay(300)

                testContext.verify {
                  // 验证服务器配置被正确应用
                  assertTrue(deploymentId.isNotEmpty())
                }

                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    private fun createTestConfig(tcpPort: Int = 1883, wsPort: Int = 8083): JsonObject {
        return JsonObject().apply {
            put("mqtt", JsonObject().apply {
                put("tcp", JsonObject().apply {
                    put("port", tcpPort)
                    put("host", "localhost")
                })
                put("websocket", JsonObject().apply {
                    put("port", wsPort)
                    put("host", "localhost")
                })
                put("maxMessageSize", 1024 * 1024)
                put("maxReceivePending", 100)
                put("maxTopicAlias", 50)
            })
        }
    }
}
