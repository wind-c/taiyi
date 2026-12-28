package com.wind.taiyi.integration

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.support.ApplicationTestInit

import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttClient
import io.vertx.mqtt.MqttClientOptions
import io.vertx.mqtt.messages.MqttSubAckMessage
import io.vertx.mqtt.messages.MqttPublishMessage
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import com.wind.taiyi.verticles.MainVerticle
import io.netty.handler.codec.mqtt.MqttQoS
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.delay
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.withTimeout
import java.nio.file.Path

@ExtendWith(VertxExtension::class)
class MqttBrokerIntegrationTest {

    private lateinit var vertx: Vertx
    private lateinit var applicationFixture: ApplicationTestInit.Fixture
    @TempDir
    lateinit var workDirectory: Path

    @BeforeEach
    fun setUp(vertx: Vertx, testContext: VertxTestContext) = runBlocking<Unit> {
        this@MqttBrokerIntegrationTest.vertx = vertx
        // MainVerticle 的子 Verticle 在构造期读取 Application 全局状态，必须先初始化
        applicationFixture = runInterruptible(Dispatchers.IO) {
            ApplicationTestInit.ensureInitialized(createTestConfig(), workDirectory)
        }
        testContext.completeNow()
    }

    @AfterEach
    fun tearDown() = runBlocking<Unit> {
        if (::applicationFixture.isInitialized) applicationFixture.closeAfter(vertx)
        else vertx.close().coAwait()
    }

    @Test
    fun `test full MQTT broker functionality`(testContext: VertxTestContext) = runBlocking {
        try {
            // Deploy the main verticle with test configuration
            val testConfig = createTestConfig()
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(testConfig)
            val deploymentId = vertx.deployVerticle(MainVerticle(), deploymentOptions).coAwait()

            // Wait for all services to start
            delay(2000)

            // Create MQTT client
            val clientOptions = MqttClientOptions().apply {
                setClientId("test-client-1")
                setUsername("testuser")
                setPassword("testpass")
            }

            val mqttClient = MqttClient.create(vertx, clientOptions)

            // Connect to broker
            mqttClient.connect(28830, "localhost").coAwait()

            // Setup message handler
            var receivedMessage: String? = null
            mqttClient.publishHandler { message ->
                receivedMessage = message.payload().toString()
                testContext.verify {
                    assert(receivedMessage == "Hello MQTT")
                }
                testContext.completeNow()
            }

            mqttClient.subscribeAndAwaitAcknowledgement("test/topic", 1)

            // Publish message
            mqttClient.publish("test/topic", io.vertx.core.buffer.Buffer.buffer("Hello MQTT"), MqttQoS.AT_LEAST_ONCE, false, false)
                .coAwait()

            delay(500)

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test retained message functionality`(testContext: VertxTestContext) = runBlocking {
        try {
            val testConfig = createTestConfig()
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(testConfig)
            vertx.deployVerticle(MainVerticle(), deploymentOptions).coAwait()

            // First client publishes retained message
            val publisher = MqttClient.create(vertx, MqttClientOptions().setClientId("publisher"))
            publisher.connect(28830, "localhost").coAwait()

            val acknowledged = CompletableDeferred<Int>()
            publisher.publishCompletionHandler { acknowledged.complete(it) }
            val packetId = publisher.publish("retained/topic",
                io.vertx.core.buffer.Buffer.buffer("Retained Message"),
              MqttQoS.AT_LEAST_ONCE, false, true).coAwait()
            // publish() only waits for the client socket write. Observe the broker PUBACK
            // before disconnecting so this exercises an accepted retained publication.
            assertEquals(packetId, withTimeout(5_000) { acknowledged.await() })

            publisher.disconnect().coAwait()

            // Second client subscribes and should receive retained message
            val subscriber = MqttClient.create(vertx, MqttClientOptions().setClientId("subscriber"))
            subscriber.connect(28830, "localhost").coAwait()

            val received = CompletableDeferred<MqttPublishMessage>()
            subscriber.publishHandler { received.complete(it) }

            subscriber.subscribeAndAwaitAcknowledgement("retained/topic", 1)

            val message = withTimeout(5_000) { received.await() }
            assertEquals("Retained Message", message.payload().toString())
            assertTrue(message.isRetain)
            testContext.completeNow()

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test QoS message delivery`(testContext: VertxTestContext) = runBlocking {
        try {
            val testConfig = createTestConfig()
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(testConfig)
            vertx.deployVerticle(MainVerticle(), deploymentOptions).coAwait()

            delay(2000)

            // Create publisher and subscriber
            val publisher = MqttClient.create(vertx, MqttClientOptions().setClientId("qos-publisher"))
            val subscriber = MqttClient.create(vertx, MqttClientOptions().setClientId("qos-subscriber"))

            publisher.connect(28830, "localhost").coAwait()
            subscriber.connect(28830, "localhost").coAwait()

            var messageCount = 0
            subscriber.publishHandler { message ->
                messageCount++
                if (messageCount == 3) {
                    testContext.verify {
                        assert(messageCount == 3)
                    }
                    testContext.completeNow()
                }
            }

            subscriber.subscribeAndAwaitAcknowledgement("qos/test", 2)

            // Send messages with different QoS levels
            publisher.publish("qos/test", io.vertx.core.buffer.Buffer.buffer("QoS 0"), MqttQoS.AT_MOST_ONCE, false, false).coAwait()
            publisher.publish("qos/test", io.vertx.core.buffer.Buffer.buffer("QoS 1"), MqttQoS.AT_LEAST_ONCE, false, false).coAwait()
            publisher.publish("qos/test", io.vertx.core.buffer.Buffer.buffer("QoS 2"), MqttQoS.EXACTLY_ONCE, false, false).coAwait()

            delay(1000)

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    private suspend fun MqttClient.subscribeAndAwaitAcknowledgement(topic: String, qos: Int) {
        val acknowledged = CompletableDeferred<MqttSubAckMessage>()
        subscribeCompletionHandler { acknowledged.complete(it) }
        val messageId = subscribe(topic, qos).coAwait()
        // subscribe() completes after the packet is sent, before the broker commits it.
        val acknowledgement = withTimeout(5_000) { acknowledged.await() }
        assertEquals(messageId, acknowledgement.messageId())
        assertEquals(listOf(qos), acknowledgement.grantedQoSLevels())
    }

    private fun createTestConfig(): JsonObject {
        return JsonObject().apply {
            put("cluster", JsonObject().apply {
                put("enabled", false)
                put("host", "localhost")
                put("port", 5701)
            })
            // MainVerticle 用根级 mqtt 覆盖 ConnectionVerticle 的部署配置，
            // 只写在 verticles.connection.config.mqtt 里不会生效（会退回默认 1883/8883）
            put("mqtt", JsonObject().apply {
                put("tcp", JsonObject().apply {
                    put("port", 28830)
                    put("host", "localhost")
                })
                put("websocket", JsonObject().apply {
                    put("port", 28831)
                    put("host", "localhost")
                    put("path", "/mqtt")
                })
                put("maxMessageSize", 8192)
            })
            // ApiServerVerticle 的配置来自根级 api（MainVerticle 部署时取出
            // taiyiConfig.api），放在 verticles.api.config 里不会被读取
            put("api", JsonObject().apply {
                put("port", E2eTestConfig.API_PORT)
                put("jwt", JsonObject().apply {
                    put("secret", "test-secret-key")
                    put("expirationTime", 3600000)
                })
            })
            put("verticles", JsonObject().apply {
                put("connection", JsonObject().apply {
                    put("instances", 1)
                    put("workerPoolSize", 10)
                    put("config", JsonObject().apply {
                        put("mqtt", JsonObject().apply {
                            put("tcp", JsonObject().apply {
                                put("port", 28830)
                                put("host", "localhost")
                            })
                            put("websocket", JsonObject().apply {
                                put("port", 28831)
                                put("host", "localhost")
                                put("path", "/mqtt")
                            })
                            put("maxMessageSize", 8192)
                        })
                    })
                })
                put("remote", JsonObject().apply {
                    put("instances", 1)
                    put("workerPoolSize", 5)
                    put("config", JsonObject().apply {
                        put("syncInterval", 30000)
                    })
                })
                put("api", JsonObject().apply {
                    put("instances", 1)
                    put("workerPoolSize", 5)
                    put("config", JsonObject().apply {
                        put("port", E2eTestConfig.API_PORT)
                        put("jwt", JsonObject().apply {
                            put("secret", "test-secret-key")
                            put("expirationTime", 3600000)
                        })
                    })
                })
                put("rules", JsonObject().apply {
                    put("instances", 1)
                    put("workerPoolSize", 5)
                    put("config", JsonObject().apply {
                        put("camel", JsonObject().apply {
                            put("autoStartup", true)
                        })
                    })
                })
            })
        }
    }
}
