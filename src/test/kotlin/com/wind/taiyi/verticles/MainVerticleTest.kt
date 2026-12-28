package com.wind.taiyi.verticles

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.support.ApplicationTestInit

import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runInterruptible
import java.nio.file.Path

@ExtendWith(VertxExtension::class)
class MainVerticleTest {

    private lateinit var vertx: Vertx
    private lateinit var applicationFixture: ApplicationTestInit.Fixture
    @TempDir
    lateinit var workDirectory: Path

    @BeforeEach
    fun setUp(vertx: Vertx, testContext: VertxTestContext) = runBlocking<Unit> {
        this@MainVerticleTest.vertx = vertx
        // The sub-verticles read Application's global state during construction, so it must be initialized first
        applicationFixture = runInterruptible(Dispatchers.IO) {
            ApplicationTestInit.ensureInitialized(minimalMqttConfig(), workDirectory)
        }
        testContext.completeNow()
    }

    @AfterEach
    fun tearDown() = runBlocking<Unit> {
        if (::applicationFixture.isInitialized) applicationFixture.closeAfter(vertx)
        else vertx.close().coAwait()
    }

    /** A minimal valid config, used only to initialize Application's global state */
    private fun minimalMqttConfig(): JsonObject = JsonObject().apply {
        put("mqtt", JsonObject().apply {
            put("tcp", JsonObject().apply {
                put("port", 28832)
                put("host", "localhost")
            })
            put("websocket", JsonObject().apply {
                put("port", 28833)
                put("host", "localhost")
            })
            put("maxMessageSize", 1024 * 1024)
            put("maxReceivePending", 100)
            put("maxTopicAlias", 50)
        })
    }

    @Test
    fun `test main verticle deployment`(testContext: VertxTestContext) = runBlocking {
        try {
            // Create minimal test configuration
            val testConfig = JsonObject().apply {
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
                // ApiServerVerticle 的配置来自根级 api（MainVerticle 会用它覆盖
                // verticles.api.config 的 deploymentOptions.config）。
                // 缺少 jwt.secret 时 JWTAuth 会抛 "Empty key" 导致整体部署失败。
                put("api", JsonObject().apply {
                    put("port", E2eTestConfig.API_PORT)
                    put("jwt", JsonObject().apply {
                        put("secret", "test-secret")
                        put("expirationTime", 3600000)
                    })
                })
                put("verticles", JsonObject().apply {
                    put("connection", JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 5)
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
                            })
                        })
                    })
                    put("remote", JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 5)
                        put("config", JsonObject())
                    })
                    put("api", JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 5)
                        put("config", JsonObject().apply {
                            put("port", E2eTestConfig.API_PORT)
                            put("jwt", JsonObject().apply {
                                put("secret", "test-secret")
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

            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(testConfig)
            val deploymentId = vertx.deployVerticle(MainVerticle(), deploymentOptions).coAwait()

            testContext.verify {
                assert(deploymentId.isNotEmpty())
            }
            testContext.completeNow()

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test verticle deployment failure handling`(testContext: VertxTestContext) = runBlocking {
        try {
            // Missing sections use defaults; a wrong section type must fail before child deployment.
            val invalidConfig = JsonObject().put("mqtt", "invalid")

            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(invalidConfig)

            val deployment = runCatching {
                vertx.deployVerticle(MainVerticle(), deploymentOptions).coAwait()
            }
            testContext.verify {
                assertTrue(deployment.isFailure, "Invalid configuration must fail deployment")
                assertTrue(vertx.deploymentIDs().isEmpty(), "Invalid configuration must not leave child deployments")
            }
            testContext.completeNow()

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }
}
