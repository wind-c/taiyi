package com.wind.taiyi.e2e

import com.wind.taiyi.Application
import com.wind.taiyi.codec.EventBusResponseCodec
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.LocalOnlyMqttPublishMessageCodec
import com.wind.taiyi.codec.SerializablePublishMessageCodec
import com.wind.taiyi.codec.SerializablePublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessageCodec
import com.wind.taiyi.codec.TransmissiblePublishMessage
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.IgniteConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ignite.IgniteConfigurator
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.verticles.MainVerticle
import com.wind.taiyi.verticles.ruleengine.ActionFactory
import com.wind.taiyi.verticles.ruleengine.ConnectorFactory
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.junit5.VertxExtension
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.extension.ExtendWith
import org.slf4j.LoggerFactory
import java.io.File
import java.nio.file.Files

/**
 * E2E测试抽象基类
 *
 * 解决核心问题：RuleEngineVerticle依赖Application.storageManager等lateinit变量，
 * 这些变量仅在Application.main()中初始化。本基类复制该初始化序列，
 * 确保MainVerticle及其子Verticle（包括RuleEngineVerticle）能正常启动。
 */
@Tag("e2e")
@ExtendWith(VertxExtension::class)
abstract class RuleEngineE2eTestBase {

    companion object {
        private val logger = LoggerFactory.getLogger(RuleEngineE2eTestBase::class.java)

        @Volatile
        private var vertx: Vertx? = null

        @Volatile
        private var ignite: Ignite? = null

        @Volatile
        private var deploymentId: String? = null

        @Volatile
        private var workDir: File? = null

        @Volatile
        private var initCount = 0

        @Synchronized
        fun getVertx(): Vertx = vertx ?: throw IllegalStateException("Vertx not initialized")

        /**
         * 初始化完整测试环境
         * 复制Application.main()的初始化序列
         */
        @BeforeAll
        @JvmStatic
        fun setupEnvironment() = runBlocking {
            if (initCount++ > 0) {
                logger.info("Environment already initialized, skipping (initCount=$initCount)")
                return@runBlocking
            }

            logger.info("Initializing E2E test environment...")

            try {
                // 1. 创建Ignite临时工作目录
                workDir = Files.createTempDirectory("ignite-e2e-").toFile()
                logger.info("Ignite work dir: ${workDir?.absolutePath}")

                // 2. 构建测试配置
                val testConfig = createTestConfig()
                val taiyiConfig = TaiyiConfig.fromJson(testConfig)

                // 3. 初始化Application全局状态
                Application.isCluster = false
                Application.nodeId = E2eTestConfig.NODE_ID
                Application.config = taiyiConfig
                Application.metricsCollector = null
                Application.handlerRegistry = HandlerRegistry()
                Application.shardKeyGenerator = ShardingKeyGenerator()
                Application.clientManager = ClientManager(taiyiConfig.mqtt)

                // 4. 启动Ignite实例
                val igniteConfig = IgniteConfigurator.createConfiguration(taiyiConfig.igniteStandalone)
                // 覆盖持久化路径到临时目录
                val dataStorageConfig = igniteConfig.dataStorageConfiguration
                dataStorageConfig.storagePath = File(workDir, "db").absolutePath
                dataStorageConfig.walPath = File(workDir, "wal").absolutePath
                dataStorageConfig.walArchivePath = File(workDir, "wal-archive").absolutePath

                ignite = Ignition.start(igniteConfig).apply {
                    if (cluster().state() != ClusterState.ACTIVE) {
                        cluster().state(ClusterState.ACTIVE)
                    }
                }
                logger.info("Ignite started successfully")

                // 5. 创建StorageManager
                val storageManager = IgniteStorageManager(
                    ignite!!,
                    taiyiConfig.igniteStandalone.cacheConfiguration
                )
                Application.storageManager = storageManager
                Application.subTreeManager = SubscriptionTreeManager(storageManager)
                logger.info("StorageManager initialized")

                // 6. 创建Vert.x实例
                val vx = Vertx.vertx(taiyiConfig.vertx.toStandaloneVertxOptions())
                vertx = vx

                // 7. 注册Codec（内联实现，避免反射调用private方法）
                vx.eventBus().registerDefaultCodec(
                    MqttPublishMessageImpl::class.java,
                    LocalOnlyMqttPublishMessageCodec()
                )
                vx.eventBus().registerDefaultCodec(
                    TransmissiblePublishMessage::class.java,
                    TransmissiblePublishMessageCodec()
                )
                vx.eventBus().registerDefaultCodec(
                    SerializablePublishMessage::class.java,
                    SerializablePublishMessageCodec()
                )
                vx.eventBus().registerDefaultCodec(
                    EventBusResponse::class.java,
                    EventBusResponseCodec()
                )
                logger.info("Codec registered")

                // 8. 部署MainVerticle
                val deploymentOptions = DeploymentOptions().setConfig(testConfig)
                deploymentId = vx.deployVerticle(MainVerticle(), deploymentOptions).coAwait()
                logger.info("MainVerticle deployed: $deploymentId")

                // 9. 等待服务就绪
                delay(E2eTestConfig.STARTUP_DELAY_MS)
                logger.info("E2E test environment ready")
            } catch (e: Exception) {
                logger.error("Failed to initialize E2E test environment", e)
                throw e
            }
        }

        @AfterAll
        @JvmStatic
        fun teardownEnvironment() = runBlocking {
            if (--initCount > 0) {
                logger.info("Other tests still running, skipping teardown (initCount=$initCount)")
                return@runBlocking
            }

            logger.info("Tearing down E2E test environment...")
            try {
                // 清理规则引擎缓存
                RuleFactory.cleanupAll()
                ActionFactory.cleanupAll()
                ConnectorFactory.cleanupAll()

                // 停止MainVerticle
                deploymentId?.let {
                    vertx?.undeploy(it)?.coAwait()
                    logger.info("MainVerticle undeployed")
                }

                // 关闭Vert.x
                vertx?.close()?.coAwait()
                logger.info("Vert.x closed")

                // 关闭Ignite
                ignite?.close()
                logger.info("Ignite closed")

                // 清理临时目录
                workDir?.let { dir ->
                    if (dir.isDirectory) {
                        dir.deleteRecursively()
                    }
                }

                // 重置Application全局变量
                resetApplicationState()
                logger.info("E2E test environment torn down")
            } catch (e: Exception) {
                logger.error("Error during teardown", e)
            }
        }

        /**
         * 构建测试用完整JsonObject配置
         * 复用MqttBrokerIntegrationTest模式，使用偏移端口
         */
        fun createTestConfig(): JsonObject {
            return JsonObject().apply {
                put("vertx", JsonObject().apply {
                    put("eventLoopPoolSize", 4)
                    put("workerPoolSize", 10)
                    put("storageType", "ignite")
                    put("cluster", JsonObject().apply {
                        put("enabled", false)
                        put("nodeId", E2eTestConfig.NODE_ID)
                        put("ha", false)
                        put("haGroup", "__TAIYI__")
                        put("quorumSize", 1)
                        put("clusterManager", "ignite")
                        put("clusterMode", "full")
                    })
                    put("eventBus", JsonObject().apply {
                        put("host", "0.0.0.0")
                        put("port", 5701)
                    })
                })
                put("verticles", JsonObject().apply {
                    put("main", JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 10)
                    })
                    put("connection", JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 10)
                    })
                    put("remote", JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 5)
                    })
                    put("api", JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 5)
                    })
                    put("rules", JsonObject().apply {
                        put("instances", 1)
                        put("workerPoolSize", 5)
                    })
                })
                put("mqtt", JsonObject().apply {
                    put("tcp", JsonObject().apply {
                        put("port", E2eTestConfig.MQTT_TCP_PORT)
                        put("host", "0.0.0.0")
                    })
                    put("websocket", JsonObject().apply {
                        put("port", E2eTestConfig.MQTT_WS_PORT)
                        put("host", "0.0.0.0")
                        put("path", "/mqtt")
                    })
                    put("maxMessageSize", 8192)
                    put("keepAliveTimeout", 60)
                    put("allowAnonymous", true)
                    put("checkAuthorization", false)
                    put("maxConnections", 1000)
                })
                put("api", JsonObject().apply {
                    put("port", E2eTestConfig.API_PORT)
                    put("ssl", JsonObject().apply {
                        put("enabled", false)
                    })
                    put("cors", JsonObject().apply {
                        put("enabled", true)
                        put("allowedOrigins", JsonArray().add("*"))
                        put("allowedMethods", JsonArray().add("GET").add("POST").add("PUT").add("DELETE").add("OPTIONS"))
                        put("allowedHeaders", JsonArray().add("Content-Type").add("Authorization"))
                    })
                    put("jwt", JsonObject().apply {
                        put("secret", "e2e-test-secret-key")
                        put("expirationTime", 3600000)
                    })
                    put("rateLimit", JsonObject().apply {
                        put("enabled", false)
                    })
                })
                put("metrics", JsonObject().apply {
                    put("enabled", false)
                    put("port", 9090)
                    put("path", "/metrics")
                    put("registries", JsonArray().add("prometheus"))
                    put("tags", JsonObject())
                })
                put("tracing", JsonObject().apply {
                    put("enabled", false)
                    put("headers", JsonObject())
                })
                put("igniteStandalone", JsonObject().apply {
                    put("instanceName", "taiyi-e2e-ignite")
                    put("clientMode", false)
                    put("peerClassLoadingEnabled", false)
                    put("metricsLogFrequency", 0)
                    put("authenticationEnabled", false)
                    put("dataStorageConfiguration", JsonObject().apply {
                        put("defaultDataRegionConfiguration", JsonObject().apply {
                            put("name", "default")
                            put("initialSize", 67108864)  // 64MB
                            put("maxSize", 268435456)     // 256MB
                            put("persistenceEnabled", true)
                            put("metricsEnabled", false)
                        })
                    })
                    put("cacheConfiguration", JsonObject().apply {
                        put("clients", JsonObject().apply {
                            put("name", "CLIENTS")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "TRANSACTIONAL")
                        })
                        put("sessions", JsonObject().apply {
                            put("name", "SESSIONS")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "TRANSACTIONAL")
                        })
                        put("subscriptions", JsonObject().apply {
                            put("name", "SUBSCRIPTIONS")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "TRANSACTIONAL")
                        })
                        put("retainedMessages", JsonObject().apply {
                            put("name", "RETAINED_MESSAGES")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 1)
                            put("atomicityMode", "TRANSACTIONAL")
                            put("writeSynchronizationMode", "FULL_SYNC")
                        })
                        put("inflightMessages", JsonObject().apply {
                            put("name", "INFLIGHT_MESSAGES")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "ATOMIC")
                        })
                        put("loginAuth", JsonObject().apply {
                            put("name", "LOGIN_AUTH")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "ATOMIC")
                        })
                        put("publishAcl", JsonObject().apply {
                            put("name", "PUBLISH_ACL")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "TRANSACTIONAL")
                            put("writeSynchronizationMode", "FULL_SYNC")
                        })
                        put("subscribeAcl", JsonObject().apply {
                            put("name", "SUBSCRIBE_ACL")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "TRANSACTIONAL")
                            put("writeSynchronizationMode", "FULL_SYNC")
                        })
                        put("rules", JsonObject().apply {
                            put("name", "RULES")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "TRANSACTIONAL")
                            put("writeSynchronizationMode", "FULL_SYNC")
                        })
                        put("actionConfigs", JsonObject().apply {
                            put("name", "ACTION_CONFIGS")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "TRANSACTIONAL")
                            put("writeSynchronizationMode", "FULL_SYNC")
                        })
                        put("connectorConfigs", JsonObject().apply {
                            put("name", "CONNECTOR_CONFIGS")
                            put("cacheMode", "PARTITIONED")
                            put("backups", 0)
                            put("atomicityMode", "TRANSACTIONAL")
                            put("writeSynchronizationMode", "FULL_SYNC")
                        })
                    })
                })
                put("igniteCluster", JsonObject().apply {
                    put("instanceName", "taiyi-e2e-ignite-cluster")
                    put("clientMode", false)
                })
                put("logging", JsonObject().apply {
                    put("level", JsonObject().apply {
                        put("root", "WARN")
                        put("com.wind.taiyi", "INFO")
                        put("io.vertx", "WARN")
                        put("org.apache.ignite", "ERROR")
                        put("org.apache.camel", "WARN")
                    })
                    put("appenders", JsonObject().apply {
                        put("console", JsonObject().apply {
                            put("enabled", true)
                        })
                        put("file", JsonObject().apply {
                            put("enabled", false)
                        })
                        put("async", JsonObject().apply {
                            put("enabled", false)
                        })
                    })
                })
                put("security", JsonObject().apply {
                    put("authentication", JsonObject().apply {
                        put("providers", JsonArray())
                    })
                    put("authorization", JsonObject().apply {
                        put("enabled", false)
                        put("defaultPolicy", "ALLOW")
                        put("rules", JsonArray())
                    })
                })
                put("integrations", JsonObject().apply {
                    put("kafka", JsonObject().apply {
                        put("enabled", false)
                    })
                    put("database", JsonObject().apply {
                        put("enabled", false)
                    })
                    put("redis", JsonObject().apply {
                        put("enabled", false)
                    })
                })
            }
        }

        private fun resetApplicationState() {
            try {
                // 使用反射重置lateinit变量
                val appClass = Application::class.java

                fun resetField(name: String) {
                    val field = appClass.getDeclaredField(name)
                    field.isAccessible = true
                    field.set(null, null)
                }

                // 不可置null的lateinit需要特殊处理
                // 仅重置可安全重置的变量
                appClass.getDeclaredField("isCluster").apply {
                    isAccessible = true
                    set(null, false)
                }
                appClass.getDeclaredField("metricsCollector").apply {
                    isAccessible = true
                    set(null, null)
                }
            } catch (e: Exception) {
                logger.warn("Failed to reset Application state", e)
            }
        }
    }
}
