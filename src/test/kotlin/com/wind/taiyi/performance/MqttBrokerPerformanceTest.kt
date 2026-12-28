package com.wind.taiyi.performance

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.support.ApplicationTestInit

import io.vertx.core.Vertx
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttClient
import io.vertx.mqtt.MqttClientOptions
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import com.wind.taiyi.verticles.MainVerticle
import io.netty.handler.codec.mqtt.MqttQoS
import kotlinx.coroutines.*
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.coroutines.CoroutineContext
import kotlin.system.measureTimeMillis
import java.nio.file.Path

@ExtendWith(VertxExtension::class)
class MqttBrokerPerformanceTest : CoroutineScope {

    private lateinit var vertx: Vertx
    private lateinit var applicationFixture: ApplicationTestInit.Fixture
    @TempDir
    lateinit var workDirectory: Path

    // 实现 CoroutineScope 接口，参考 CoroutineVerticle 的实现
    override val coroutineContext: CoroutineContext by lazy {
        vertx.dispatcher() + SupervisorJob()
    }

    // 可调整的测试参数
    private val clientCount = 1000              // 客户端数量
    private val messagesPerSecond = 10          // 每秒发送消息数
    private val testDurationSeconds = 30        // 测试持续时间
    private val batchSize = 50                  // 批量连接大小

    @BeforeEach
    fun setUp(vertx: Vertx, testContext: VertxTestContext) = runBlocking<Unit> {
        this@MqttBrokerPerformanceTest.vertx = vertx
        // MainVerticle 的子 Verticle 在构造期读取 Application 全局状态，必须先初始化
        applicationFixture = runInterruptible(Dispatchers.IO) {
            ApplicationTestInit.ensureInitialized(createSimpleConfig(), workDirectory)
        }
        testContext.completeNow()
    }

    @AfterEach
    fun tearDown() = runBlocking<Unit> {
        this@MqttBrokerPerformanceTest.coroutineContext[Job]?.cancelAndJoin()
        if (::applicationFixture.isInitialized) applicationFixture.closeAfter(vertx)
        else vertx.close().coAwait()
    }

    @Test
    fun `test concurrent connections performance`(testContext: VertxTestContext) {
        runBlocking {
            try {
                // 部署 broker
                val deploymentId = vertx.deployVerticle(MainVerticle(),
                  io.vertx.core.DeploymentOptions().setConfig(createSimpleConfig())).coAwait()

                delay(2000) // 等待启动

                println("=== 并发连接性能测试 ===")
                println("目标客户端数: $clientCount")

                val stats = PerformanceStats()
                val clients = connectClientsInBatches(stats)

                testContext.verify {
                  val successRate = (stats.connectedClients.get().toDouble() / clientCount * 100).toInt()
                  println("连接成功率: $successRate% (${stats.connectedClients.get()}/$clientCount)")
                  assert(stats.connectedClients.get() > clientCount * 0.8) // 至少80%成功
                }

                cleanupClients(clients)
                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test message throughput performance`(testContext: VertxTestContext) {
        runBlocking {
            try {
                // 部署 broker
                val deploymentId = vertx.deployVerticle(MainVerticle(),
                  io.vertx.core.DeploymentOptions().setConfig(createSimpleConfig())).coAwait()

                delay(2000)

                println("=== 消息吞吐量性能测试 ===")
                println("客户端数: $clientCount")
                println("每秒消息数: $messagesPerSecond")
                println("测试时长: ${testDurationSeconds}秒")

                val stats = PerformanceStats()
                val clients = connectClientsInBatches(stats)

                // 设置消息接收
                setupMessageHandlers(clients, stats)

                // 开始发送消息
                val sendingTime = measureTimeMillis {
                    startControlledMessageSending(clients, stats)
                    delay((testDurationSeconds * 1000).toLong())
                }

                // 输出结果
                printThroughputResults(stats, sendingTime)

                testContext.verify {
                    assert(stats.messagesSent.get() > 0)
                    assert(stats.messagesReceived.get() > 0)
                }

                cleanupClients(clients)
                vertx.undeploy(deploymentId).coAwait()
                testContext.completeNow()

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test configurable performance scenario`(testContext: VertxTestContext) {
      runBlocking {
        try {
          // 可配置的测试参数
          val testClientCount = 500
          val testMessagesPerSecond = 5
          val testDuration = 20

          println("=== 可配置性能测试 ===")
          println("客户端数量: $testClientCount")
          println("每秒消息数: $testMessagesPerSecond")
          println("测试时长: ${testDuration}秒")

          val deploymentId = vertx.deployVerticle(MainVerticle(),
            io.vertx.core.DeploymentOptions().setConfig(createSimpleConfig())).coAwait()

          delay(2000)

          val stats = PerformanceStats()
          val clients = createConfigurableClients(testClientCount, stats)

          setupMessageHandlers(clients, stats)
          startConfigurableMessageSending(clients, stats, testMessagesPerSecond, testDuration)

          delay((testDuration * 1000).toLong())

          printThroughputResults(stats, testDuration * 1000L)
          cleanupClients(clients)

          vertx.undeploy(deploymentId).coAwait()
          testContext.verify {
            assert(stats.connectedClients.get() > 0)
          }
          testContext.completeNow()

        } catch (e: Exception) {
          testContext.failNow(e)
        }
      }
    }

    /**
     * 分批连接客户端
     */
    private suspend fun connectClientsInBatches(stats: PerformanceStats): List<MqttClient> {
      val clients = mutableListOf<MqttClient>()

      for (batch in 0 until clientCount step batchSize) {
        val batchEnd = minOf(batch + batchSize, clientCount)

        // 现在可以直接使用 async，因为类实现了 CoroutineScope
        val batchJobs = (batch until batchEnd).map { clientId ->
          async<MqttClient?> {
            try {
              val client = MqttClient.create(vertx,
                MqttClientOptions().setClientId("client-$clientId"))
              client.connect(28830, "localhost").coAwait()
              stats.connectedClients.incrementAndGet()
              client
            } catch (e: Exception) {
              stats.connectionErrors.incrementAndGet()
              null
            }
          }
        }

        val batchClients = batchJobs.awaitAll().filterNotNull()
        clients.addAll(batchClients)

        if (batch % 200 == 0) {
            println("已连接: ${stats.connectedClients.get()}/$clientCount")
        }
      }

      return clients
    }

    /**
     * 创建可配置数量的客户端
     */
    private suspend fun createConfigurableClients(clientCount: Int, stats: PerformanceStats): List<MqttClient> {
      val clients = mutableListOf<MqttClient>()

      for (batch in 0 until clientCount step batchSize) {
        val batchEnd = minOf(batch + batchSize, clientCount)

        val batchJobs = (batch until batchEnd).map { clientId ->
          async<MqttClient?> {
            try {
              val client = MqttClient.create(vertx,
                MqttClientOptions().setClientId("config-client-$clientId"))
              client.connect(28830, "localhost").coAwait()
              stats.connectedClients.incrementAndGet()
              client
            } catch (e: Exception) {
              stats.connectionErrors.incrementAndGet()
              null
            }
          }
        }

        val batchClients = batchJobs.awaitAll().filterNotNull()
        clients.addAll(batchClients)
      }

      return clients
    }

    /**
     * 设置消息处理器
     */
    private suspend fun setupMessageHandlers(clients: List<MqttClient>, stats: PerformanceStats) {
      clients.forEach { client ->
        client.publishHandler {
          stats.messagesReceived.incrementAndGet()
        }
        client.subscribe("test/topic", 0).coAwait()
      }
    }

    /**
     * 控制速率的消息发送
     */
    private fun startControlledMessageSending(clients: List<MqttClient>, stats: PerformanceStats) {
      val intervalMs = 1000L / messagesPerSecond

      clients.forEach { client ->
        launch {  // 现在可以直接使用 launch
          repeat(testDurationSeconds * messagesPerSecond) { msgIndex ->
            try {
              client.publish("test/topic",
                io.vertx.core.buffer.Buffer.buffer("msg-$msgIndex"),
                MqttQoS.AT_MOST_ONCE, false, false).coAwait()
              stats.messagesSent.incrementAndGet()
              delay(intervalMs)
            } catch (e: Exception) {
              stats.sendErrors.incrementAndGet()
            }
          }
        }
      }
    }

    /**
     * 可配置的消息发送
     */
    private fun startConfigurableMessageSending(
      clients: List<MqttClient>,
      stats: PerformanceStats,
      messagesPerSecond: Int,
      durationSeconds: Int
    ) {
      val intervalMs = 1000L / messagesPerSecond

      clients.forEach { client ->
        launch {
          repeat(durationSeconds * messagesPerSecond) { msgIndex ->
            try {
              client.publish("test/topic",
                io.vertx.core.buffer.Buffer.buffer("config-msg-$msgIndex"),
                MqttQoS.AT_MOST_ONCE, false, false).coAwait()
              stats.messagesSent.incrementAndGet()
              delay(intervalMs)
            } catch (e: Exception) {
              stats.sendErrors.incrementAndGet()
            }
          }
        }
      }
    }

    /**
     * 清理客户端
     */
    private suspend fun cleanupClients(clients: List<MqttClient>) {
      clients.chunked(batchSize).forEach { batch ->
        val jobs = batch.map { client ->
          async<Unit> {
            try {
              client.disconnect().coAwait()
            } catch (e: Exception) {
              // 忽略断开连接错误
            }
          }
        }
        jobs.awaitAll()
      }
    }

    /**
     * 输出吞吐量结果
     */
    private fun printThroughputResults(stats: PerformanceStats, duration: Long) {
      println("\n=== 测试结果 ===")
      println("连接客户端: ${stats.connectedClients.get()}")
      println("发送消息: ${stats.messagesSent.get()}")
      println("接收消息: ${stats.messagesReceived.get()}")
      println("发送错误: ${stats.sendErrors.get()}")

      val actualThroughput = stats.messagesSent.get() * 1000.0 / duration
      val expectedThroughput = stats.connectedClients.get() * messagesPerSecond

      println("实际吞吐量: ${actualThroughput.toInt()} msg/sec")
      println("期望吞吐量: $expectedThroughput msg/sec")

      if (expectedThroughput > 0) {
        val efficiency = (actualThroughput / expectedThroughput * 100).toInt()
        println("吞吐量效率: $efficiency%")
      }

      // 计算消息传输成功率
      val deliveryRate = if (stats.messagesSent.get() > 0) {
        (stats.messagesReceived.get().toDouble() / stats.messagesSent.get() * 100).toInt()
      } else 0
      println("消息传输成功率: $deliveryRate%")
    }

    /**
     * 简化的配置
     */
    private fun createSimpleConfig() = io.vertx.core.json.JsonObject().apply {
        // API 配置来自根级 api；缺 secret 会让 MainVerticle 部署 API 时抛 Empty key
        put("api", io.vertx.core.json.JsonObject().apply {
            put("port", E2eTestConfig.API_PORT)
            put("jwt", io.vertx.core.json.JsonObject().apply {
                put("secret", "test-secret")
                put("expirationTime", 3600000)
            })
        })
        put("mqtt", io.vertx.core.json.JsonObject().apply {
          put("tcp", io.vertx.core.json.JsonObject().apply {
            put("port", 28830)
            put("host", "localhost")
          })
          put("websocket", io.vertx.core.json.JsonObject().apply {
            put("port", 28838)
            put("host", "localhost")
          })
          put("maxMessageSize", 65536)
          put("maxReceivePending", 1000)
          put("maxTopicAlias", 100)
        })
    }
}

/**
 * 性能统计
 */
data class PerformanceStats(
    val connectedClients: AtomicInteger = AtomicInteger(0),
    val connectionErrors: AtomicInteger = AtomicInteger(0),
    val messagesSent: AtomicLong = AtomicLong(0),
    val messagesReceived: AtomicLong = AtomicLong(0),
    val sendErrors: AtomicInteger = AtomicInteger(0)
)
