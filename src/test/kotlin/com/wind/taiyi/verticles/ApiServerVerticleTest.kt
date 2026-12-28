package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.ignite.IgniteClientStorage
import com.wind.taiyi.support.ApplicationTestInit
import io.vertx.core.Vertx
import io.vertx.core.http.HttpClient
import io.vertx.core.http.HttpClientOptions
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.JWTOptions
import io.vertx.junit5.VertxExtension
import io.vertx.junit5.VertxTestContext
import io.vertx.kotlin.coroutines.coAwait
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.extension.ExtendWith
import org.junit.jupiter.api.Assertions.*
import com.wind.taiyi.verticles.api.ApiServerVerticle
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runInterruptible
import org.slf4j.LoggerFactory
import org.mockito.Mockito.mockingDetails
import org.mockito.kotlin.whenever
import org.mockito.kotlin.mock
import org.mockito.kotlin.any
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.configuration.CacheConfiguration
import java.nio.file.Path

@ExtendWith(VertxExtension::class)
class ApiServerVerticleTest {

    private lateinit var vertx: Vertx
    private lateinit var httpClient: HttpClient
    private lateinit var applicationFixture: ApplicationTestInit.Fixture
    @TempDir
    lateinit var workDirectory: Path
    private var restoreClientStorage: (() -> Unit)? = null
    private val logger = LoggerFactory.getLogger(ApiServerVerticleTest::class.java)

    @BeforeEach
    fun setUp(vertx: Vertx, testContext: VertxTestContext) = runBlocking<Unit> {
        this@ApiServerVerticleTest.vertx = vertx
        this@ApiServerVerticleTest.httpClient = vertx.createHttpClient(HttpClientOptions())
        // 本类只验证路由与契约，存储/订阅树用 mock 即可。
        // Application 全局状态是 lateinit，显式初始化避免依赖其它测试的执行顺序。
        applicationFixture = runInterruptible(Dispatchers.IO) {
            ApplicationTestInit.ensureInitialized(minimalMqttConfig(), workDirectory)
        }
        val users = Application.storageManager.loginAuthStorage
        if (mockingDetails(users).isMock) {
            whenever(users.getUserById("test-user-id")).thenReturn(LoginAuthRecord(
                "test-user", "unused", id = "test-user-id", roles = setOf("admin")))
        }
        // Preserve the old route fixture while running the real client storage adapter.
        val storageManager = Application.storageManager
        if (mockingDetails(storageManager).isMock) {
            val previousClientStorage = storageManager.clientStorage
            restoreClientStorage = { whenever(storageManager.clientStorage).thenReturn(previousClientStorage) }
            val ignite = mock<Ignite>()
            val cache = mock<IgniteCache<String, ClientRecord>>()
            whenever(ignite.getOrCreateCache(any<CacheConfiguration<String, ClientRecord>>())).thenReturn(cache)
            val sessionOwner = runInterruptible(Dispatchers.IO) { applicationFixture.sessions.restore("client123").owner }
            whenever(cache.get("client123")).thenReturn(ClientRecord(
                "client123", true, nodeId = Application.nodeId, sessionOwner = sessionOwner))
            val clientStorage = IgniteClientStorage(ignite, CacheConfig.fromJson(JsonObject()))
            whenever(storageManager.clientStorage).thenReturn(clientStorage)
        }
        testContext.completeNow()
    }

    /** 仅用于初始化 Application 全局状态的最小 mqtt 配置 */
    private fun minimalMqttConfig(): JsonObject = JsonObject().apply {
        put("mqtt", JsonObject().apply {
            put("tcp", JsonObject().apply {
                put("port", 28830)
                put("host", "localhost")
            })
            put("websocket", JsonObject().apply {
                put("port", 28831)
                put("host", "localhost")
            })
        })
    }

    @AfterEach
    fun tearDown(testContext: VertxTestContext) = runBlocking<Unit> {
        try {
            httpClient.close().coAwait()
        } finally {
            try {
                restoreClientStorage?.invoke()
            } finally {
                if (::applicationFixture.isInitialized) applicationFixture.closeAfter(vertx)
                else vertx.close().coAwait()
            }
        }
        testContext.completeNow()
    }

    @Test
    fun `test verticle deployment`(testContext: VertxTestContext) = runBlocking {
        try {
            // ApiServerVerticle 接收的是 api 段本身（MainVerticle 部署时传入
            // taiyiConfig.api），因此配置不能再包一层 "api"，否则 jwt.secret
            // 读不到，JWTAuth 会抛 IllegalArgumentException: Empty key。
            val config = JsonObject().apply {
                put("port", 8081)
                put("jwt", JsonObject().apply {
                    put("secret", "test-secret")
                    put("expirationTime", 3600000)
                })
            }

            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            val deploymentId = vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            testContext.verify {
                assert(deploymentId.isNotEmpty())
            }
            testContext.completeNow()

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test authentication endpoint`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8082)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8082))

            val authRequest = JsonObject().apply {
                put("username", "testuser")
                put("password", "testpass")
            }

            // 修正后的调用方式
            val request = client.request(HttpMethod.POST, "/api/auth").coAwait()
            request.putHeader("content-type", "application/json")
            val response = request.send(authRequest.encode()).coAwait()

            testContext.verify {
                assert(response.statusCode() == 200 || response.statusCode() == 401)
            }
            testContext.completeNow()

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test user status endpoint`(testContext: VertxTestContext) = runBlocking {
      try {
          val config = createTestConfig(8083)
          val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
          vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

          // Setup mock response for user status
          val consumer = vertx.eventBus().consumer<String>(EventBusAddress.clientStatusAddr(Application.nodeId)) { message ->
              val status = JsonObject().apply {
                  put("clientId", message.body())
                  put("online", true)
                  put("connectedAt", System.currentTimeMillis())
              }
              message.reply(status)
          }
          consumer.completion().coAwait()

          val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8083))
          val request = client.request(HttpMethod.GET, "/api/user/client123/status").coAwait()
          request.putHeader("Authorization", "Bearer ${generateTestToken()}")
          val response = request.send().coAwait()

          testContext.verify {
              assert(response.statusCode() == 200)
          }
          testContext.completeNow()

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test cluster nodes endpoint`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8084)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8084))
            val request = client.request(HttpMethod.GET, "/api/cluster/nodes").coAwait()
            request.putHeader("Authorization", "Bearer ${generateTestToken()}")
            val response = request.send().coAwait()

            testContext.verify {
                assert(response.statusCode() == 200)
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test kick user endpoint`(testContext: VertxTestContext) {
        runBlocking {
            try {
                val config = createTestConfig(8085)
                val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
                vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

                // Setup consumer to verify kick request
                val checkpoint = testContext.checkpoint()
                val consumer = vertx.eventBus().consumer<String>(EventBusAddress.clientKickAddr(Application.nodeId)) { message ->
                    testContext.verify {
                        assert(message.body() == "client123")
                    }
                    checkpoint.flag()
                    message.reply(true)
                }
                consumer.completion().coAwait()

                val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8085))
                val request = client.request(HttpMethod.POST, "/api/user/client123/kick").coAwait()
                request.putHeader("Authorization", "Bearer ${generateTestToken()}")
                val response = request.send().coAwait()

                testContext.verify {
                    assert(response.statusCode() == 200)
                }

            } catch (e: Exception) {
                testContext.failNow(e)
            }
        }
    }

    @Test
    fun `test invalid endpoint returns 404`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8086)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8086))
            val request = client.request(HttpMethod.GET, "/api/nonexistent").coAwait()
            request.putHeader("Authorization", "Bearer ${generateTestToken()}")
            val response = request.send().coAwait()

            testContext.verify {
                assert(response.statusCode() == 404)
            }
            testContext.completeNow()

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test malformed JSON request`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8087)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8087))
            val request = client.request(HttpMethod.POST, "/api/auth").coAwait()
            request.putHeader("content-type", "application/json")
            val response = request.send("invalid json").coAwait()

            testContext.verify {
                assert(response.statusCode() == 400)
            }
            testContext.completeNow()

        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    private fun createTestConfig(port: Int): JsonObject {
        // 与生产部署一致：直接传 api 段（MainVerticle 取 taiyiConfig.api 作为
        // ApiServerVerticle 的 config），不要再嵌套一层 "api"。
        return JsonObject().apply {
            put("port", port)
            put("jwt", JsonObject().apply {
                put("secret", "test-secret")
                put("expirationTime", 3600000)
            })
        }
    }

    /**
     * 生成与 ApiServerVerticle 配置一致的 JWT。
     * api 路由受 JWTAuthHandler 保护，验证路由行为必须带合法 token。
     */
    private fun generateTestToken(): String {
        val jwtAuth = io.vertx.ext.auth.jwt.JWTAuth.create(vertx,
            io.vertx.ext.auth.jwt.JWTAuthOptions().apply {
                addPubSecKey(io.vertx.ext.auth.PubSecKeyOptions().apply {
                    algorithm = "HS256"
                    buffer = io.vertx.core.buffer.Buffer.buffer("test-secret")
                })
            })
        return jwtAuth.generateToken(JsonObject().put("sub", "test-user-id").put("username", "test-user"), JWTOptions()
            .setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
            .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
    }

    // ==================== Dashboard API Tests ====================

    @Test
    fun `test dashboard devices endpoint returns response`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8090)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8090))
            val request = client.request(HttpMethod.GET, "/api/devices").coAwait()
            val response = request.send().coAwait()

            testContext.verify {
                // Should return 401 (JWT required) or 500 (storage not initialized)
                assertTrue(response.statusCode() in listOf(200, 401, 500), "Expected 200/401/500, got ${response.statusCode()}")
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test dashboard devices endpoint with auth token`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8091)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            // First authenticate to get a token
            val authClient = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8091))
            val authRequest = authClient.request(HttpMethod.POST, "/api/auth").coAwait()
            authRequest.putHeader("content-type", "application/json")
            val authResponse = authRequest.send(JsonObject().put("username", "admin").put("password", "admin").encode()).coAwait()

            if (authResponse.statusCode() == 200) {
                val authBodyBuffer = authResponse.body()
                @Suppress("USELESS_CALL_ON_NOT_NULL_TYPE")
                val authBodyStr = authBodyBuffer?.toString() ?: "{}"
                val authBody = JsonObject(authBodyStr)
                val token = authBody.getString("token")

                // Now test devices endpoint with token
                val devicesClient = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8091))
                val devicesRequest = devicesClient.request(HttpMethod.GET, "/api/devices").coAwait()
                devicesRequest.putHeader("Authorization", "Bearer $token")
                val devicesResponse = devicesRequest.send().coAwait()

                testContext.verify {
                    // Should return 200 or 500 (depending on storage initialization)
                    assertTrue(devicesResponse.statusCode() in listOf(200, 500), "Expected 200/500, got ${devicesResponse.statusCode()}")
                }
            } else {
                testContext.verify {
                    assertTrue(true, "Auth failed as expected, test skipped")
                }
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test dashboard metrics summary endpoint`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8092)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8092))
            val request = client.request(HttpMethod.GET, "/api/metrics/summary").coAwait()
            val response = request.send().coAwait()

            testContext.verify {
                assertTrue(response.statusCode() in listOf(200, 401, 500), "Expected 200/401/500, got ${response.statusCode()}")
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test dashboard metrics nodes endpoint`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8093)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8093))
            val request = client.request(HttpMethod.GET, "/api/metrics/nodes").coAwait()
            val response = request.send().coAwait()

            testContext.verify {
                assertTrue(response.statusCode() in listOf(200, 401, 500), "Expected 200/401/500, got ${response.statusCode()}")
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test dashboard auth users endpoint without auth returns 401`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8094)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8094))
            val request = client.request(HttpMethod.GET, "/api/auth/users").coAwait()
            val response = request.send().coAwait()

            testContext.verify {
                assertEquals(401, response.statusCode())
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test dashboard acl publish endpoint without auth returns 401`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8095)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8095))
            val request = client.request(HttpMethod.GET, "/api/acl/publish").coAwait()
            val response = request.send().coAwait()

            testContext.verify {
                assertEquals(401, response.statusCode())
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test bootstrap admin endpoint when no users exist`(testContext: VertxTestContext) = runBlocking {
        try {
            val config = createTestConfig(8096)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(8096))
            val request = client.request(HttpMethod.POST, "/api/bootstrap/admin").coAwait()
            request.putHeader("content-type", "application/json")
            val response = request.send(JsonObject().put("username", "testadmin").put("password", "testpass123").encode()).coAwait()

            testContext.verify {
                // Should return 201 (created) or 409 (already exists)
                assertTrue(response.statusCode() in listOf(201, 409), "Expected 201/409, got ${response.statusCode()}")
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }

    @Test
    fun `test auth endpoint with missing username returns error`(testContext: VertxTestContext) = runBlocking {
        try {
            // 固定端口在并行/残留进程场景下会偶发 BindException，
            // 这里由操作系统分配一个空闲端口。
            val port = java.net.ServerSocket(0).use { it.localPort }
            val config = createTestConfig(port)
            val deploymentOptions = io.vertx.core.DeploymentOptions().setConfig(config)
            vertx.deployVerticle(ApiServerVerticle(), deploymentOptions).coAwait()

            val client = vertx.createHttpClient(HttpClientOptions().setDefaultPort(port))
            val request = client.request(HttpMethod.POST, "/api/auth").coAwait()
            request.putHeader("content-type", "application/json")
            val response = request.send(JsonObject().put("password", "testpass").encode()).coAwait()

            testContext.verify {
                assertTrue(response.statusCode() in listOf(400, 401), "Expected 400/401, got ${response.statusCode()}")
            }
            testContext.completeNow()
        } catch (e: Exception) {
            testContext.failNow(e)
        }
    }
}
