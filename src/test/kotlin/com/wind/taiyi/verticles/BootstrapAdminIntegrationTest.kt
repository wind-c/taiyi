package com.wind.taiyi.verticles

import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.Application
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.AuthDataManager
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.verticles.api.ApiServerVerticle
import io.vertx.core.DeploymentOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.client.HttpResponse
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertFalse
import java.net.ServerSocket
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class BootstrapAdminIntegrationTest {
    private lateinit var vertx: Vertx
    private lateinit var client: WebClient
    private val nodes = mutableListOf<Ignite>()
    private val stores = mutableListOf<IgniteStorageManager>()
    private val ports = mutableListOf<Int>()
    private val deployments = mutableListOf<String>()
    private lateinit var discoveryPorts: List<Int>
    private lateinit var caches: CacheConfigurations
    private lateinit var work: Path
    private var previousStorage: com.wind.taiyi.storage.StorageManager? = null
    private var previousConfig: TaiyiConfig? = null
    private var previousNode: String? = null
    private var previousCluster = false

    @BeforeAll
    fun start() = runBlocking<Unit> {
        previousStorage = runCatching { Application.storageManager }.getOrNull()
        previousConfig = runCatching { Application.config }.getOrNull()
        previousNode = runCatching { Application.nodeId }.getOrNull()
        previousCluster = Application.isCluster
        work = Files.createTempDirectory("taiyi-bootstrap-")
        vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(8))
        client = WebClient.create(vertx)
        Application.config = TaiyiConfig.fromJson(JsonObject())
        Application.nodeId = "bootstrap-test"
        Application.isCluster = false
        discoveryPorts = listOf(freePort(), freePort())
        repeat(2) { nodes.add(Ignition.start(nodeConfig(it, discoveryPorts))) }
        caches = CacheConfigurations.fromJson(JsonObject().put("loginAuth", JsonObject()
            .put("name", CacheName.LOGIN_AUTH).put("cacheMode", "REPLICATED")
            .put("atomicityMode", "ATOMIC").put("writeSynchronizationMode", "FULL_SYNC")))
        nodes.forEach { node ->
            val storage = IgniteStorageManager(node, caches)
            stores.add(storage)
            Application.storageManager = storage
            val port = freePort()
            ports.add(port)
            deployments.add(vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(JsonObject()
                .put("port", port).put("jwt", JsonObject().put("secret", "bootstrap-integration-test-secret"))
            )).coAwait())
        }
        stores.first().loginAuthStorage.getAllUsers() // Warm SQL on the test thread.
    }

    @BeforeEach
    fun clearUsers() {
        nodes.first().cache<String, LoginAuthRecord>(CacheName.LOGIN_AUTH).clear()
    }

    @AfterAll
    fun stop() = runBlocking<Unit> {
        try {
            if (::client.isInitialized) client.close()
            if (::vertx.isInitialized) withTimeout(15_000) { vertx.close().coAwait() }
        } finally {
            try {
                nodes.asReversed().forEach { it.close() }
                if (::work.isInitialized) check(work.toFile().deleteRecursively())
            } finally {
                previousStorage?.let { Application.storageManager = it }
                previousConfig?.let { Application.config = it }
                previousNode?.let { Application.nodeId = it }
                Application.isCluster = previousCluster
            }
        }
    }

    @Test
    fun `an existing differently named user closes bootstrap on either node`() = runBlocking {
        stores.first().loginAuthStorage.saveUser(LoginAuthRecord("seeded-user", AuthDataManager.hashPassword(PASSWORD)))

        val response = bootstrap(1, "another-admin")

        assertEquals(409, response.statusCode())
        assertEquals(listOf("seeded-user"), stores.last().loginAuthStorage.getAllUsers().map { it.username })
    }

    @Test
    fun `an inactive seed also closes bootstrap on both nodes`() = runBlocking {
        stores.first().loginAuthStorage.saveUser(LoginAuthRecord("inactive-seed", "legacy-hash", isActive = false))

        assertEquals(409, bootstrap(0, "first-admin").statusCode())
        assertEquals(409, bootstrap(1, "second-admin").statusCode())
        assertEquals(listOf("inactive-seed"), stores.last().loginAuthStorage.getAllUsers().map { it.username })
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `concurrent requests on two nodes create exactly one initial user`(sameUsername: Boolean) = runBlocking {
        val start = CompletableDeferred<Unit>()
        val requests = (0 until 12).map { index ->
            async {
                start.await()
                val username = if (sameUsername) "initial-admin" else "admin-$index"
                username to bootstrapWithRetry(index % 2, username)
            }
        }
        start.complete(Unit)
        val responses = requests.awaitAll()

        assertEquals(1, responses.count { it.second.statusCode() == 200 })
        assertEquals(11, responses.count { it.second.statusCode() == 409 })
        val winner = responses.single { it.second.statusCode() == 200 }.first
        stores.forEach { store ->
            assertEquals(listOf(winner), store.loginAuthStorage.getAllUsers().map { it.username })
        }
        assertEquals(200, login(0, winner).statusCode())
        assertEquals(200, login(1, winner).statusCode())
    }

    @Test
    fun `concurrent legacy logins on two nodes migrate to one shared password hash`() = runBlocking {
        val legacy = LoginAuthRecord(
            username = "legacy-admin",
            password = "5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8",
            createdAt = 100,
            lastLoginAt = 42,
            id = "legacy-admin-id"
        )
        stores.first().loginAuthStorage.saveUser(legacy)
        val start = CompletableDeferred<Unit>()
        val requests = (0 until 2).map { node ->
            async {
                start.await()
                login(node, legacy.username, "password")
            }
        }

        start.complete(Unit)
        requests.awaitAll().forEach { assertEquals(200, it.statusCode()) }

        val migrated = stores.map { it.loginAuthStorage.getAllUsers().single() }
        val passwordHash = migrated.first().password
        assertTrue(passwordHash.startsWith("\$argon2id\$v=19\$"))
        assertFalse(passwordHash == legacy.password)
        migrated.forEach { assertEquals(legacy.copy(password = passwordHash), it) }
        repeat(2) { node ->
            assertEquals(200, login(node, legacy.username, "password").statusCode())
            assertEquals(passwordHash, stores[node].loginAuthStorage.getUser(legacy.username)?.password)
        }
    }

    @Test
    fun `remote role grants and revocations are immediately visible on both nodes and preserve newer credentials`() {
        val id = "cluster-role-user"
        val primary = requireNotNull(nodes.first().affinity<String>(CacheName.LOGIN_AUTH).mapKeyToNode(id))
        val primaryIndex = nodes.indexOfFirst { it.cluster().localNode().id() == primary.id() }
        assertTrue(primaryIndex >= 0)
        val remoteIndex = 1 - primaryIndex
        assertFalse(nodes[remoteIndex].affinity<String>(CacheName.LOGIN_AUTH)
            .isPrimary(nodes[remoteIndex].cluster().localNode(), id))
        val primaryStorage = stores[primaryIndex].loginAuthStorage
        val remoteStorage = stores[remoteIndex].loginAuthStorage
        val original = LoginAuthRecord(
            username = "cluster-operator", password = "initial-hash", id = id,
            createdAt = 100, lastLoginAt = 42, roles = setOf("client")
        )
        primaryStorage.saveUser(original)
        stores.forEach { store ->
            assertEquals(original, store.loginAuthStorage.getUserById(id))
            assertEquals(original, store.loginAuthStorage.getUser(original.username))
        }

        // Invoking from a non-primary node exercises the serialized remote entry processor.
        assertTrue(remoteStorage.updateRoles(original, setOf("admin", "client")))
        val administrator = original.copy(roles = setOf("admin", "client"))
        stores.forEach { store ->
            assertEquals(administrator, store.loginAuthStorage.getUserById(id))
            assertEquals(administrator, store.loginAuthStorage.getUser(original.username))
            assertEquals(listOf(administrator), store.loginAuthStorage.getAllUsers())
        }

        // A role update using this older snapshot must retain the primary's newer values.
        primaryStorage.updatePassword(original.username, "reset-hash")
        val beforeLoginUpdate = System.currentTimeMillis()
        primaryStorage.updateLastLogin(original.username)
        val lastLogin = requireNotNull(primaryStorage.getUserById(id)?.lastLoginAt)
        assertTrue(lastLogin in beforeLoginUpdate..System.currentTimeMillis())

        assertTrue(remoteStorage.updateRoles(administrator, setOf("client")))

        val revoked = original.copy(password = "reset-hash", lastLoginAt = lastLogin)
        // FULL_SYNC must make revocation visible at both public read boundaries without polling.
        stores.forEach { store ->
            assertEquals(revoked, store.loginAuthStorage.getUserById(id))
            assertEquals(revoked, store.loginAuthStorage.getUser(original.username))
            assertEquals(listOf(revoked), store.loginAuthStorage.getAllUsers())
        }
    }

    @Test
    fun `concurrent configured seeds on two nodes preserve exactly one complete user`() = runBlocking {
        val candidates = listOf(
            LoginAuthRecord("configured-operator", "first-hash", createdAt = 100, lastLoginAt = 42, roles = setOf("admin")),
            LoginAuthRecord("configured-operator", "second-hash", createdAt = 200, lastLoginAt = 84, roles = setOf("client"))
        )
        val start = CompletableDeferred<Unit>()
        val attempts = stores.indices.map { node ->
            async(Dispatchers.IO) {
                start.await()
                node to stores[node].loginAuthStorage.createConfiguredUserIfAbsent(candidates[node])
            }
        }

        start.complete(Unit)
        val results = attempts.awaitAll()

        assertEquals(1, results.count { it.second })
        assertEquals(1, results.count { !it.second })
        val winner = candidates[results.single { it.second }.first]
            .copy(id = "taiyi-configured-user:configured-operator")
        stores.forEach { store ->
            assertEquals(listOf(winner), store.loginAuthStorage.getAllUsers())
            assertEquals(winner, store.loginAuthStorage.getUser(winner.username))
            assertEquals(winner, store.loginAuthStorage.getUserById(requireNotNull(winner.id)))
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["inactive", "revoked"])
    fun `configured seeds on either node never overwrite an inactive or revoked legacy user`(state: String) {
        val original = LoginAuthRecord(
            "existing-operator", "preserved-hash", createdAt = 100, lastLoginAt = 42,
            id = "legacy-random-user-key", roles = setOf("admin")
        )
        val users = stores.first().loginAuthStorage
        users.saveUser(original)
        val expected = if (state == "inactive") {
            users.deactivateUser(original.username)
            original.copy(isActive = false)
        } else {
            assertTrue(users.updateRoles(original, setOf("client")))
            original.copy(roles = setOf("client"))
        }
        val configured = LoginAuthRecord(original.username, "replacement-hash", roles = setOf("admin"))

        stores.forEach { store ->
            assertFalse(store.loginAuthStorage.createConfiguredUserIfAbsent(configured))
            assertEquals(listOf(expected), store.loginAuthStorage.getAllUsers())
        }
    }

    @Test
    fun `deactivating all users does not reopen bootstrap`() = runBlocking {
        assertEquals(200, bootstrap(0, "initial-admin").statusCode())
        stores.last().loginAuthStorage.deactivateUser("initial-admin")

        assertEquals(409, bootstrap(0, "replacement-admin").statusCode())
        assertEquals(409, bootstrap(1, "replacement-admin").statusCode())
        assertFalse(stores.first().loginAuthStorage.getAllUsers().single().isActive)
    }

    @Test
    fun `ordinary user creation racing bootstrap leaves a consistent user store`() = runBlocking {
        val start = CompletableDeferred<Unit>()
        val seed = async(Dispatchers.IO) {
            start.await()
            stores.first().loginAuthStorage.saveUser(LoginAuthRecord("seed", "legacy-hash"))
        }
        val initial = async {
            start.await()
            bootstrap(1, "initial-admin")
        }
        start.complete(Unit)
        seed.await()
        val response = initial.await()
        assertTrue(response.statusCode() in listOf(200, 409))
        val expected = if (response.statusCode() == 200) setOf("seed", "initial-admin") else setOf("seed")
        stores.forEach { assertEquals(expected, it.loginAuthStorage.getAllUsers().map { user -> user.username }.toSet()) }
        assertEquals(409, bootstrap(0, "another-admin").statusCode())
    }

    @Test
    fun `rolling node restart preserves bootstrap closure and login`() = runBlocking {
        assertEquals(200, bootstrap(0, "initial-admin").statusCode())
        vertx.undeploy(deployments[0]).coAwait()
        nodes[0].close()
        nodes[0] = Ignition.start(nodeConfig(0, discoveryPorts))
        nodes[0].cache<String, LoginAuthRecord>(CacheName.LOGIN_AUTH).rebalance().get()
        stores[0] = IgniteStorageManager(nodes[0], caches)
        Application.storageManager = stores[0]
        deployments[0] = vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(JsonObject()
            .put("port", ports[0]).put("jwt", JsonObject().put("secret", "bootstrap-integration-test-secret"))
        )).coAwait()

        assertEquals(409, bootstrap(0, "another-admin").statusCode())
        assertEquals(409, bootstrap(1, "another-admin").statusCode())
        assertEquals(200, login(0, "initial-admin").statusCode())
        assertEquals(200, login(1, "initial-admin").statusCode())
    }

    private suspend fun login(node: Int, username: String, password: String = PASSWORD) = withTimeout(15_000) {
        client.post(ports[node], "127.0.0.1", "/api/auth")
            .sendJsonObject(JsonObject().put("username", username).put("password", password)).coAwait()
    }

    private suspend fun bootstrap(node: Int, username: String) = withTimeout(15_000) {
        client.post(ports[node], "127.0.0.1", "/api/bootstrap/admin")
            .sendJsonObject(JsonObject().put("username", username).put("password", PASSWORD)).coAwait()
    }

    private suspend fun bootstrapWithRetry(node: Int, username: String): HttpResponse<Buffer> = withTimeout(15_000) {
        var response = bootstrap(node, username)
        while (response.statusCode() == 503) {
            assertEquals("1", response.getHeader("Retry-After"))
            delay(1_000)
            response = bootstrap(node, username)
        }
        response
    }

    private fun nodeConfig(index: Int, discoveryPorts: List<Int>): IgniteConfiguration = IgniteConfiguration().apply {
        userAttributes = mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION)
        igniteInstanceName = "bootstrap-${UUID.randomUUID()}"
        consistentId = "bootstrap-node-$index"
        localHost = "127.0.0.1"
        workDirectory = work.resolve("node-$index").toString()
        gridLogger = Slf4jLogger()
        failureHandler = StopNodeFailureHandler()
        metricsLogFrequency = 0
        publicThreadPoolSize = 2
        systemThreadPoolSize = 2
        queryThreadPoolSize = 2
        stripedPoolSize = 2
        serviceThreadPoolSize = 2
        dataStreamerThreadPoolSize = 2
        asyncCallbackPoolSize = 2
        setUtilityCachePoolSize(2)
        managementThreadPoolSize = 2
        rebalanceThreadPoolSize = 1
        clientConnectorConfiguration = null
        connectorConfiguration = null
        discoverySpi = TcpDiscoverySpi().setLocalPort(discoveryPorts[index]).setLocalPortRange(0)
            .setIpFinder(TcpDiscoveryVmIpFinder().setAddresses(discoveryPorts.map { "127.0.0.1:$it" }))
        communicationSpi = TcpCommunicationSpi().setLocalPort(freePort()).setLocalPortRange(0)
        dataStorageConfiguration = DataStorageConfiguration().setDefaultDataRegionConfiguration(
            DataRegionConfiguration().setInitialSize(32L * 1024 * 1024).setMaxSize(128L * 1024 * 1024)
        )
    }

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }

    private companion object {
        const val PASSWORD = "bootstrap-test-password"
    }
}
