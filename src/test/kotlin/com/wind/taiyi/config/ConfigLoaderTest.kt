package com.wind.taiyi.config

import io.vertx.core.Vertx
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import kotlinx.coroutines.runBlocking

@ExtendWith(VertxExtension::class)
class ConfigLoaderTest {

    private lateinit var vertx: Vertx

    @BeforeEach
    fun setUp(vertx: Vertx, testContext: VertxTestContext) {
        this.vertx = vertx
        testContext.completeNow()
    }

    @Test
    fun `test config loading from YAML`(testContext: VertxTestContext) = runBlocking {
        try {
            // This test would require a test config file
            // For now, we'll test the data classes
            val testJson = io.vertx.core.json.JsonObject().apply {
                put("vertx", io.vertx.core.json.JsonObject().apply {
                    put("cluster", io.vertx.core.json.JsonObject().apply {
                        put("enabled", true)
                        put("nodeId", "test-node")
                    })
                })
                put("verticles", io.vertx.core.json.JsonObject().apply {
                    put("connection", io.vertx.core.json.JsonObject().apply {
                        put("instances", 2)
                        put("workerPoolSize", 15)
                        put("config", io.vertx.core.json.JsonObject())
                    })
                    put("remote", io.vertx.core.json.JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 10)
                        put("config", io.vertx.core.json.JsonObject())
                    })
                    put("api", io.vertx.core.json.JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 10)
                        put("config", io.vertx.core.json.JsonObject())
                    })
                    put("rules", io.vertx.core.json.JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 5)
                        put("config", io.vertx.core.json.JsonObject())
                    })
                })
                put("mqtt", io.vertx.core.json.JsonObject().apply {
                    put("tcp", io.vertx.core.json.JsonObject().apply {
                        put("host", "0.0.0.0")
                        put("port", 1883)
                    })
                    put("websocket", io.vertx.core.json.JsonObject().apply {
                        put("host", "0.0.0.0")
                        put("port", 8883)
                        put("path", "/mqtt")
                    })
                    put("maxMessageSize", 8192)
                })
                put("api", io.vertx.core.json.JsonObject().apply {
                    put("port", 8080)
                    put("jwt", io.vertx.core.json.JsonObject().apply {
                        put("secret", "test-secret")
                        put("expirationTime", 3600000)
                    })
                })
                put("metrics", io.vertx.core.json.JsonObject().apply {
                    put("enabled", true)
                    put("port", 9090)
                })
            }

            val config = TaiyiConfig.fromJson(testJson)

            testContext.verify {
                assert(config.vertx.cluster.enabled == true)
                assert(config.verticles.connection.instances == 2)
                assert(config.mqtt.tcp.port == 1883)
                assert(config.api.port == 8080)
                assert(config.metrics.enabled == true)
            }
            testContext.completeNow()

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `load external config directory should parse authoritative config successfully`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = ConfigLoader.loadConfig(vertx, "config")

            testContext.verify {
                assertTrue(config.vertx.cluster.enabled)
                assertEquals("sharding", config.vertx.cluster.clusterMode)
                assertEquals("taiyi-node-1", config.vertx.cluster.nodeId)
                assertEquals(1883, config.mqtt.tcp.port)
                assertEquals(8081, config.api.port)
                assertEquals("taiyi-cluster-1", config.igniteCluster.instanceName)
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }
}
