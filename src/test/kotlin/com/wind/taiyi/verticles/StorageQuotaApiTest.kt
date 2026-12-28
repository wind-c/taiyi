package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.StorageLimits
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.HttpMethod
import io.vertx.core.json.JsonObject
import io.vertx.ext.auth.JWTOptions
import io.vertx.ext.auth.PubSecKeyOptions
import io.vertx.ext.auth.jwt.JWTAuth
import io.vertx.ext.auth.jwt.JWTAuthOptions
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.ServerSocket
import java.nio.file.Path
import java.util.UUID

class StorageQuotaApiTest {
    @TempDir
    lateinit var workDir: Path

    @Test
    fun `quota refusals return HTTP 507 with explicit capacity error details`() = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val configuration = IgniteConfiguration().apply {
            setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
            setIgniteInstanceName("storage-quota-api-${UUID.randomUUID()}")
            setConsistentId("storage-quota-api")
            setWorkDirectory(workDir.toString())
            setLocalHost("127.0.0.1")
            setClusterStateOnStart(ClusterState.ACTIVE)
            setMetricsLogFrequency(0)
            setFailureHandler(StopNodeFailureHandler())
            setClientConnectorConfiguration(null)
            setPublicThreadPoolSize(2)
            setSystemThreadPoolSize(2)
            setStripedPoolSize(2)
            setQueryThreadPoolSize(2)
            setDataStreamerThreadPoolSize(2)
            setServiceThreadPoolSize(2)
            setUtilityCachePoolSize(2)
            setManagementThreadPoolSize(2)
            setRebalanceThreadPoolSize(1)
            setDiscoverySpi(TcpDiscoverySpi().apply {
                setLocalAddress("127.0.0.1")
                setIpFinder(TcpDiscoveryVmIpFinder(true))
            })
            setDataStorageConfiguration(DataStorageConfiguration().apply {
                setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                    setInitialSize(64L * 1024 * 1024)
                    setMaxSize(128L * 1024 * 1024)
                    setPersistenceEnabled(false)
                })
            })
        }
        Ignition.start(configuration).use { ignite ->
            val manager = IgniteStorageManager(ignite, safeConfigurations(), StorageLimits(
                publishAclMaxEntries = 1,
                subscribeAclMaxEntries = 1,
                rulesMaxEntries = 1,
                actionConfigsMaxEntries = 1,
                connectorConfigsMaxEntries = 1
            ))
            manager.loginAuthStorage.saveUser(LoginAuthRecord(
                "quota-admin", "unused", id = "quota-admin-id", roles = setOf("admin")
            ))
            Application.storageManager = manager
            Application.config = TaiyiConfig.fromJson(JsonObject())
            Application.nodeId = "storage-quota-api"
            Application.isCluster = false
            val vertx = Vertx.vertx()
            val client = WebClient.create(vertx)
            try {
                val port = ServerSocket(0).use { it.localPort }
                val secret = "storage-quota-api-test-secret"
                val token = JWTAuth.create(vertx, JWTAuthOptions().addPubSecKey(PubSecKeyOptions()
                    .setAlgorithm("HS256").setBuffer(Buffer.buffer(secret))))
                    .generateToken(JsonObject().put("sub", "quota-admin-id").put("username", "quota-admin"),
                        JWTOptions().setAlgorithm("HS256").setIssuer("taiyi-mqtt-broker")
                            .setAudience(listOf("taiyi-clients")).setExpiresInSeconds(3600))
                withTimeout(10_000) {
                    vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(
                        JsonObject().put("port", port).put("jwt", JsonObject().put("secret", secret))
                    )).coAwait()
                }

                suspend fun request(method: HttpMethod, path: String, body: JsonObject? = null): HttpResponse<Buffer> =
                    withTimeout(10_000) {
                        val request = client.request(method, port, "127.0.0.1", path)
                            .putHeader("Authorization", "Bearer $token")
                        if (body == null) request.send().coAwait() else request.sendJsonObject(body).coAwait()
                    }

                val connector = request(HttpMethod.POST, "/api/connectors", JsonObject()
                    .put("name", "Quota connector").put("type", "HTTP")
                    .put("config", JsonObject().put("url", "http://127.0.0.1:1/unused")))
                assertEquals(201, connector.statusCode(), connector.bodyAsString())
                val connectorId = connector.bodyAsJsonObject().getJsonObject("data").getString("id")

                fun assertQuotaResponse(response: HttpResponse<Buffer>, resource: String) {
                    assertEquals(507, response.statusCode(), response.bodyAsString())
                    val body = response.bodyAsJsonObject()
                    assertEquals(false, body.getBoolean("success"))
                    assertEquals(1204, body.getInteger("errorCode"))
                    assertEquals("STORAGE_QUOTA_EXCEEDED", body.getString("errorType"))
                    assertEquals(resource, body.getString("resource"))
                    assertEquals("entries", body.getString("dimension"))
                    assertEquals(1L, body.getLong("limit"))
                    assertEquals(1L, body.getLong("current"))
                    assertEquals(2L, body.getLong("requested"))
                }

                assertQuotaResponse(request(HttpMethod.POST, "/api/connectors", JsonObject()
                    .put("name", "Quota connector 2").put("type", "HTTP")
                    .put("config", JsonObject().put("url", "http://127.0.0.1:1/unused"))),
                    "connectorConfigs")

                val action = request(HttpMethod.POST, "/api/actions", JsonObject()
                    .put("name", "Quota action").put("type", "MESSAGE_FORWARD")
                    .put("connectorId", connectorId).put("config", JsonObject()))
                assertEquals(201, action.statusCode(), action.bodyAsString())
                assertQuotaResponse(request(HttpMethod.POST, "/api/actions", JsonObject()
                    .put("name", "Quota action 2").put("type", "MESSAGE_FORWARD")
                    .put("connectorId", connectorId).put("config", JsonObject())),
                    "actionConfigs")

                val rule = request(HttpMethod.POST, "/api/rules", JsonObject()
                    .put("name", "Quota rule").put("script", "SELECT * FROM x")
                    .put("topicFilter", "quota/#").put("eventType", "MESSAGE_PUBLISH")
                    .put("conditionType", "SQL").put("actionIds", io.vertx.core.json.JsonArray()))
                assertEquals(201, rule.statusCode(), rule.bodyAsString())
                assertQuotaResponse(request(HttpMethod.POST, "/api/rules", JsonObject()
                    .put("name", "Quota rule 2").put("script", "SELECT * FROM x")
                    .put("topicFilter", "quota/#").put("eventType", "MESSAGE_PUBLISH")
                    .put("conditionType", "SQL").put("actionIds", io.vertx.core.json.JsonArray())),
                    "rules")

                val publishAcl = request(HttpMethod.POST, "/api/acl/publish", JsonObject()
                    .put("clientId", "quota-client").put("topicPattern", "quota/#").put("allowed", true))
                assertEquals(201, publishAcl.statusCode(), publishAcl.bodyAsString())
                assertQuotaResponse(request(HttpMethod.POST, "/api/acl/publish", JsonObject()
                    .put("clientId", "quota-client-2").put("topicPattern", "quota/#").put("allowed", true)),
                    "publishAcl")

                val subscribeAcl = request(HttpMethod.POST, "/api/acl/subscribe", JsonObject()
                    .put("clientId", "quota-client").put("topicPattern", "quota/+").put("allowed", true))
                assertEquals(201, subscribeAcl.statusCode(), subscribeAcl.bodyAsString())
                assertQuotaResponse(request(HttpMethod.POST, "/api/acl/subscribe", JsonObject()
                    .put("clientId", "quota-client-2").put("topicPattern", "quota/+").put("allowed", true)),
                    "subscribeAcl")
            } finally {
                withContext(NonCancellable) {
                    try {
                        client.close()
                    } finally {
                        withTimeout(10_000) { vertx.close().coAwait() }
                    }
                }
                previousStorage?.let { Application.storageManager = it }
                previousConfig?.let { Application.config = it }
                previousNode?.let { Application.nodeId = it }
                Application.isCluster = previousCluster
            }
        }
    }

    private fun safeConfigurations(): CacheConfigurations {
        val json = JsonObject()
        listOf(
            "clients", "sessions", "retainedMessages", "subscriptions", "inflightMessages",
            "loginAuth", "publishAcl", "subscribeAcl", "rules", "actionConfigs", "connectorConfigs"
        ).forEach { name -> json.put(name, JsonObject().put("backups", 0)) }
        json.put("ownedSessions", JsonObject().apply {
            listOf("headers", "subscriptions", "inflight", "cleanup", "publications", "receipts")
                .forEach { name -> put(name, JsonObject().put("backups", 0)) }
        })
        return CacheConfigurations.fromJson(json)
    }
}
