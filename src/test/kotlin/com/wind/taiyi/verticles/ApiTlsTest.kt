package com.wind.taiyi.verticles

import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.support.TlsTestCertificates
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.ApiServerVerticle
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.ResourceLock
import org.junit.jupiter.api.parallel.Resources
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.io.DataInputStream
import java.io.IOException
import java.net.BindException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketTimeoutException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.nio.file.Files
import java.nio.file.Path
import java.security.UnrecoverableKeyException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeoutException
import javax.net.ssl.SSLException
import javax.net.ssl.SSLHandshakeException

class ApiTlsTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun `trusted HTTPS client bootstraps an administrator and authenticates through the configured API listener`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withApi(certificates) {
            deployApi()
            val credentials = credentials("https-admin")
            val bootstrap = runCatching { request(certificates, apiPort, "/api/bootstrap/admin", credentials) }

            assertTrue(bootstrap.isSuccess,
                "Configured HTTPS must accept a trusted, hostname-verified client: ${bootstrap.exceptionOrNull()}")
            val created = bootstrap.getOrThrow()
            assertEquals(200, created.statusCode())
            assertEquals(HttpClient.Version.HTTP_1_1, created.version())
            assertTrue(created.sslSession().isPresent, "Successful API traffic must use a real TLS session")
            assertEquals(true, JsonObject(created.body()).getBoolean("success"))
            assertEquals("https-admin", JsonObject(created.body()).getString("username"))

            val authentication = request(certificates, apiPort, "/api/auth", credentials)

            assertEquals(200, authentication.statusCode())
            val authenticated = JsonObject(authentication.body())
            assertEquals(true, authenticated.getBoolean("success"))
            assertTrue(authenticated.getString("token").orEmpty().isNotBlank(),
                "The HTTPS request must reach real storage-backed authentication and return its token")
        }
    }

    @ParameterizedTest(name = "{0} accepts {1} over HTTPS")
    @CsvSource("REQUIRED,TRUSTED", "REQUEST,NONE", "REQUEST,TRUSTED")
    fun `HTTPS client authentication accepts the configured valid identities`(mode: String, identity: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trust = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.valueOf(identity))
        }
        withApi(certificates, clientAuthentication(mode, trust)) {
            deployApi()

            assertSuccessfulBootstrap(request(certificates, apiPort, "/api/bootstrap/admin", credentials(),
                clientIdentity = client, protocols = listOf("TLSv1.2")))
            if (identity == "TRUSTED") assertCertificateWasSelected(client)
        }
    }

    @Test
    fun `required HTTPS client authentication rejects a client without a certificate`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trust = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) { certificates.clientContext() }
        withApi(certificates, clientAuthentication("REQUIRED", trust)) {
            deployApi()

            assertRejected(runCatching {
                request(certificates, apiPort, "/api/bootstrap/admin", credentials(),
                    clientIdentity = client, protocols = listOf("TLSv1.2"))
            })
        }
    }

    @ParameterizedTest(name = "{0} rejects a submitted foreign client certificate over HTTPS")
    @ValueSource(strings = ["REQUIRED", "REQUEST"])
    fun `HTTPS client authentication rejects an actually submitted untrusted certificate`(mode: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trust = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.FOREIGN)
        }
        withApi(certificates, clientAuthentication(mode, trust)) {
            deployApi()

            assertRejected(runCatching {
                request(certificates, apiPort, "/api/bootstrap/admin", credentials(),
                    clientIdentity = client, protocols = listOf("TLSv1.2"))
            })
            assertCertificateWasSelected(client)
        }
    }

    @Test
    fun `required HTTPS authentication rejects a trusted certificate with the wrong private key`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trust = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.WRONG_KEY)
        }
        withApi(certificates, clientAuthentication("REQUIRED", trust)) {
            deployApi()

            assertRejected(runCatching {
                request(certificates, apiPort, "/api/bootstrap/admin", credentials(),
                    clientIdentity = client, protocols = listOf("TLSv1.2"))
            })
            assertCertificateWasSelected(client)
        }
    }

    @ParameterizedTest(name = "independent HTTPS client rejects {0}")
    @ValueSource(strings = ["untrusted-server", "hostname-mismatch"])
    fun `the independent HTTPS client verifies server trust and hostname`(condition: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(trustServer = condition != "untrusted-server")
        }
        withApi(certificates) {
            deployApi()

            val rejected = runCatching {
                request(certificates, apiPort, "/api/bootstrap/admin", credentials(), clientIdentity = client,
                    host = if (condition == "hostname-mismatch") "127.0.0.2" else "127.0.0.1")
            }

            assertRejected(rejected)
            if (condition == "hostname-mismatch") {
                val causes = generateSequence(rejected.exceptionOrNull()) { it.cause }.toList()
                assertTrue(causes.any { it is SSLHandshakeException }, "Hostname rejection must occur during TLS handshake")
                assertTrue(causes.any {
                    it.message.orEmpty().contains("127.0.0.2") &&
                        it.message.orEmpty().contains("subject alternative", ignoreCase = true)
                }, "The real handshake must reject the certificate SAN for 127.0.0.2, rather than fail to connect")
            }
        }
    }

    @Test
    fun `enabled API TLS rejects a plaintext HTTP request`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withApi(certificates) {
            deployApi()

            assertRejected(runCatching {
                request(certificates, apiPort, "/api/bootstrap/admin", credentials(), secure = false)
            }, requireTlsFailure = false)
        }
    }

    @Test
    fun `disabled API TLS ignores unusable TLS options and retains plaintext HTTP business`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val disabled = JsonObject().put("enabled", false)
            .put("keyStore", directory.resolve("missing-key-store").toString()).put("keyStorePassword", "wrong-password")
            .put("trustStore", directory.resolve("missing-trust-store").toString()).put("trustStorePassword", "wrong-password")
            .put("clientAuth", "UNKNOWN_AUTH").put("enabledProtocols", JsonArray(listOf("TLSv9.9")))
            .put("enabledCipherSuites", JsonArray(listOf("UNKNOWN_CIPHER")))
        withApi(certificates, disabled) {
            deployApi()

            assertSuccessfulBootstrap(request(certificates, apiPort, "/api/bootstrap/admin", credentials(), secure = false),
                secure = false)
        }
    }

    @Test
    fun `HTTPS loads PKCS12 identity content from an unrelated file suffix`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val keyStore = runInterruptible(Dispatchers.IO) { certificates.serverStoreAs("PKCS12") }
        withApi(certificates, JsonObject().put("keyStore", keyStore.toString())) {
            deployApi()

            assertSuccessfulBootstrap(request(certificates, apiPort, "/api/bootstrap/admin", credentials()))
        }
    }

    @Test
    fun `HTTPS protocol policy accepts TLS 1_2 and excludes TLS 1_3`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withApi(certificates, JsonObject().put("enabledProtocols", JsonArray(listOf("TLSv1.2")))) {
            deployApi()

            assertRejected(runCatching {
                request(certificates, apiPort, "/api/bootstrap/admin", credentials(), protocols = listOf("TLSv1.3"))
            })
            val accepted = request(certificates, apiPort, "/api/bootstrap/admin", credentials(), protocols = listOf("TLSv1.2"))

            assertSuccessfulBootstrap(accepted)
            assertEquals("TLSv1.2", accepted.sslSession().orElseThrow().protocol)
        }
    }

    @Test
    fun `HTTPS cipher policy negotiates its configured cipher and excludes another cipher`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val allowed = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"
        val excluded = "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"
        val ssl = JsonObject().put("enabledProtocols", JsonArray(listOf("TLSv1.2")))
            .put("enabledCipherSuites", JsonArray(listOf(allowed)))
        withApi(certificates, ssl) {
            deployApi()

            assertRejected(runCatching {
                request(certificates, apiPort, "/api/bootstrap/admin", credentials(),
                    protocols = listOf("TLSv1.2"), ciphers = listOf(excluded))
            })
            val accepted = request(certificates, apiPort, "/api/bootstrap/admin", credentials(),
                protocols = listOf("TLSv1.2"), ciphers = listOf(allowed))

            assertSuccessfulBootstrap(accepted)
            assertEquals("TLSv1.2", accepted.sslSession().orElseThrow().protocol)
            assertEquals(allowed, accepted.sslSession().orElseThrow().cipherSuite)
        }
    }

    @ParameterizedTest(name = "API TLS {0} fails without retaining deployments or listeners")
    @ValueSource(strings = ["wrong-key-password", "certificate-only", "required-without-trust", "unknown-protocol"])
    fun `invalid API TLS configuration fails deployment and releases its resources`(condition: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val invalid = runInterruptible(Dispatchers.IO) {
            when (condition) {
                "wrong-key-password" -> JsonObject().put("keyStorePassword", "wrong-password")
                "certificate-only" -> JsonObject().put("keyStore", certificates.certificateOnlyServerStore().toString())
                "required-without-trust" -> JsonObject().put("clientAuth", "REQUIRED")
                else -> JsonObject().put("enabledProtocols", JsonArray(listOf("TLSv1.2", "TLSv9.9")))
            }
        }
        withApi(certificates, invalid) {
            val deployment = runCatching { deployApi() }

            assertFailedDeployment(deployment)
            val causes = generateSequence(deployment.exceptionOrNull()) { it.cause }.toList()
            when (condition) {
                "wrong-key-password" -> assertTrue(causes.any { it is UnrecoverableKeyException })
                "certificate-only" -> assertTrue(causes.any { it is IllegalArgumentException && it.message.orEmpty().contains("private key") })
                "required-without-trust" -> assertTrue(causes.any { it is IllegalArgumentException && it.message.orEmpty().contains("explicit trustStore") })
                else -> assertTrue(causes.any { it is IllegalArgumentException && it.message.orEmpty().contains("Unsupported TLS protocol") })
            }
        }
    }

    @Test
    fun `Main forwards HTTPS API configuration while its separately configured TCP MQTT stays plaintext`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withApi(certificates) {
            deployMain()

            assertSuccessfulBootstrap(request(certificates, apiPort, "/api/bootstrap/admin", credentials()))
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), plainTcpConnect(tcpPort),
                "API TLS must not enable TLS on the independently configured MQTT TCP listener")
        }
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    fun `production Main accepts secure listeners and serves authenticated HTTPS traffic`() = runBlocking {
        val previous = System.getProperty("environment")
        System.setProperty("environment", "production")
        try {
            val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
            val ssl = JsonObject().put("enabled", true)
                .put("keyStore", certificates.serverKeyStore.toString())
                .put("keyStorePassword", TlsTestCertificates.PASSWORD)
            val secure = JsonObject()
                .put("mqtt", JsonObject().put("allowAnonymous", false).put("checkAuthorization", true)
                    .put("tcp", JsonObject().put("ssl", ssl.copy()))
                    .put("websocket", JsonObject().put("ssl", ssl.copy())))
                .put("api", JsonObject().put("jwt", JsonObject()
                    .put("secret", "production-main-test-jwt-key-at-least-32-characters")))
            withApi(certificates, configurationOverrides = secure) {
                deployMain()
                val account = credentials("production-admin")

                assertSuccessfulBootstrap(request(certificates, apiPort, "/api/bootstrap/admin", account))
                val login = request(certificates, apiPort, "/api/auth", account)

                assertEquals(200, login.statusCode())
                assertTrue(login.sslSession().isPresent)
                assertTrue(JsonObject(login.body()).getString("token").orEmpty().isNotBlank())
                vertx.eventBus().request<JsonObject>(MainVerticle.SHUTDOWN_ADDRESS, JsonObject()).coAwait()
            }
        } finally {
            if (previous == null) System.clearProperty("environment") else System.setProperty("environment", previous)
        }
    }

    @Test
    fun `Main rolls back MQTT and prior services when HTTPS identity loading fails`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withApi(certificates, JsonObject().put("keyStorePassword", "wrong-password")) {
            val deployment = runCatching { deployMain() }

            assertFailedDeployment(deployment)
            assertTrue(generateSequence(deployment.exceptionOrNull()) { it.cause }.any { it is UnrecoverableKeyException },
                "Main must reach the API TLS identity loader after starting MQTT and fail on its configured password")
        }
    }

    @Test
    fun `API TLS uses its Verticle deployment configuration independently of global API configuration`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withApi(certificates) {
            val differentGlobal = configuration.copy()
            differentGlobal.getJsonObject("api").put("ssl", JsonObject().put("enabled", false)
                .put("keyStore", directory.resolve("global-missing-key-store").toString()))
            Application.config = TaiyiConfig.fromJson(differentGlobal)

            deployApi()

            assertSuccessfulBootstrap(request(certificates, apiPort, "/api/bootstrap/admin", credentials()))
        }
    }

    @Test
    fun `HTTPS bind failure releases the failed API deployment`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withApi(certificates) {
            ServerSocket().use { conflict ->
                runInterruptible(Dispatchers.IO) { conflict.bind(InetSocketAddress("127.0.0.1", apiPort)) }
                val deployment = runCatching { deployApi() }

                assertTrue(deployment.isFailure)
                assertNoSuppressedFailures(deployment.exceptionOrNull())
                assertTrue(generateSequence(deployment.exceptionOrNull()) { it.cause }.any { it is BindException },
                    "Valid API TLS must reach the actual bind conflict before failing")
                assertTrue(vertx.deploymentIDs().isEmpty())
            }
            assertPortsAvailable()
        }
    }

    @Test
    fun `HTTPS can undeploy and redeploy without retaining listeners or losing stored credentials`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withApi(certificates) {
            val credentials = credentials()
            val first = deployApi()
            assertSuccessfulBootstrap(request(certificates, apiPort, "/api/bootstrap/admin", credentials))

            withTimeout(15_000) { vertx.undeploy(first).coAwait() }
            assertPortsAvailable()
            val second = deployApi()
            val authentication = request(certificates, apiPort, "/api/auth", credentials)

            assertTrue(first != second)
            assertEquals(200, authentication.statusCode())
            assertEquals(true, JsonObject(authentication.body()).getBoolean("success"))
            assertTrue(JsonObject(authentication.body()).getString("token").orEmpty().isNotBlank())
            assertEquals(1, vertx.deploymentIDs().size)
        }
    }

    private fun credentials(username: String = "https-admin-${UUID.randomUUID()}"): JsonObject =
        JsonObject().put("username", username).put("password", "https-bootstrap-password")

    private fun clientAuthentication(mode: String, trust: Path): JsonObject = JsonObject().put("clientAuth", mode)
        .put("trustStore", trust.toString()).put("trustStorePassword", TlsTestCertificates.PASSWORD)

    private fun assertSuccessfulBootstrap(response: HttpResponse<String>, secure: Boolean = true) {
        assertEquals(200, response.statusCode())
        assertEquals(true, JsonObject(response.body()).getBoolean("success"))
        assertEquals(HttpClient.Version.HTTP_1_1, response.version())
        assertEquals(secure, response.sslSession().isPresent, "The business response must use the configured transport")
    }

    private fun assertCertificateWasSelected(client: TlsTestCertificates.ClientContext) {
        assertTrue(client.certificateSelections.get() > 0, "The independent JDK client must select the explicit certificate")
        assertTrue(client.certificateChainReads.get() > 0, "The TLS handshake must read the selected certificate chain")
    }

    private fun assertRejected(exchange: Result<*>, requireTlsFailure: Boolean = true) {
        assertTrue(exchange.isFailure, "Rejected clients must not obtain an HTTP business response")
        val failure = exchange.exceptionOrNull()
        assertNoSuppressedFailures(failure)
        val causes = generateSequence(failure) { it.cause }.toList()
        assertTrue(causes.none { it is TimeoutException || it is HttpTimeoutException ||
            it is SocketTimeoutException || it is TimeoutCancellationException },
            "A timeout cannot prove an actual transport rejection: $failure")
        assertTrue(if (requireTlsFailure) causes.any { it is SSLException } else failure is IOException,
            "Rejection must occur at the TLS or HTTP connection boundary, rather than in the fixture: $failure")
    }

    private suspend fun plainTcpConnect(port: Int): List<Int> = runInterruptible(Dispatchers.IO) {
        Socket().use { socket ->
            socket.soTimeout = 5_000
            socket.connect(InetSocketAddress("127.0.0.1", port), 5_000)
            val id = "https-separate-mqtt-${UUID.randomUUID()}".toByteArray(Charsets.UTF_8)
            val header = byteArrayOf(0, 4, 'M'.code.toByte(), 'Q'.code.toByte(), 'T'.code.toByte(),
                'T'.code.toByte(), 4, 2, 0, 60)
            socket.outputStream.write(byteArrayOf(0x10, (header.size + 2 + id.size).toByte()) + header +
                byteArrayOf(0, id.size.toByte()) + id)
            val input = DataInputStream(socket.inputStream)
            val acknowledgement = List(4) { input.readUnsignedByte() }
            socket.outputStream.write(byteArrayOf(0xE0.toByte(), 0))
            acknowledgement
        }
    }

    private suspend fun request(certificates: TlsTestCertificates, port: Int, path: String,
                                body: JsonObject, clientIdentity: TlsTestCertificates.ClientContext? = null,
                                secure: Boolean = true, protocols: List<String> = emptyList(),
                                ciphers: List<String> = emptyList(), host: String = "127.0.0.1"): HttpResponse<String> = runInterruptible(Dispatchers.IO) {
        val context = clientIdentity?.context ?: certificates.trustedClientContext()
        val parameters = context.defaultSSLParameters.apply {
            endpointIdentificationAlgorithm = "HTTPS"
            if (protocols.isNotEmpty()) this.protocols = protocols.toTypedArray()
            if (ciphers.isNotEmpty()) cipherSuites = ciphers.toTypedArray()
        }
        val client = HttpClient.newBuilder().sslContext(context).sslParameters(parameters)
            .version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(5)).build()
        var primaryFailure: Throwable? = null
        try {
            val scheme = if (secure) "https" else "http"
            val request = HttpRequest.newBuilder(URI("$scheme://$host:$port$path"))
                .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.encode())).build()
            client.send(request, HttpResponse.BodyHandlers.ofString())
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            runCatching {
                client.shutdownNow()
                check(client.awaitTermination(Duration.ofSeconds(5))) { "Independent HTTPS client did not terminate" }
            }.onFailure { cleanup -> primaryFailure?.addSuppressed(cleanup) ?: throw cleanup }
        }
    }

    private suspend fun withApi(certificates: TlsTestCertificates, sslOverrides: JsonObject = JsonObject(),
                                configurationOverrides: JsonObject = JsonObject(),
                                test: suspend Api.() -> Unit) {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousManager = runCatching { Application.clientManager }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousShardKeys = runCatching { Application.shardKeyGenerator }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousMetrics = Application.metricsCollector
        val previousCluster = Application.isCluster
        val previousSharding = Application.isSharding
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        vertx.configureBlockingTasks(maxConcurrent = 4, maxQueued = 64)
        var ignite: Ignite? = null
        var primaryFailure: Throwable? = null
        try {
            val work = Files.createDirectory(directory.resolve("ignite"))
            val started = runInterruptible(Dispatchers.IO) {
                Ignition.start(nodeConfig(work)).also { ignite = it }
            }
            val storage = runInterruptible(Dispatchers.IO) {
                IgniteStorageManager(started, CacheConfigurations.fromJson(JsonObject()))
            }
            val ports = generateSequence { freePort() }.distinct().take(3).toList()
            val apiConfiguration = JsonObject().put("port", ports[0])
                .put("jwt", JsonObject().put("secret", "https-api-test-jwt-secret"))
                .put("ssl", JsonObject().put("enabled", true)
                    .put("keyStore", certificates.serverKeyStore.toString())
                    .put("keyStorePassword", TlsTestCertificates.PASSWORD).mergeIn(sslOverrides))
            val configuration = JsonObject().put("api", apiConfiguration)
                .put("mqtt", JsonObject().put("allowAnonymous", true).put("checkAuthorization", false)
                    .put("connectionTimeout", 10_000)
                    .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", ports[1]))
                    .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", ports[2])))
                .mergeIn(configurationOverrides, true)
            val config = TaiyiConfig.fromJson(configuration)
            val manager = ClientManager(config.mqtt)
            Application.config = config
            Application.storageManager = storage
            Application.clientManager = manager
            Application.subTreeManager = SubscriptionTreeManager(storage)
            Application.handlerRegistry = HandlerRegistry()
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.nodeId = "https-api-test"
            Application.metricsCollector = null
            Application.isCluster = false
            Application.isSharding = false
            Api(vertx, ports[0], ports[1], ports[2], configuration).test()
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            try {
                withContext(NonCancellable) {
                    val failures = mutableListOf<Throwable>()
                    suspend fun finish(action: suspend () -> Unit) {
                        runCatching { withTimeout(20_000) { action() } }.onFailure { failures.add(it) }
                    }
                    finish { vertx.close().coAwait() }
                    finish { runInterruptible(Dispatchers.IO) { ignite?.close() } }
                    if (failures.isNotEmpty()) {
                        val cleanup = IllegalStateException("HTTPS API test cleanup failed", failures.first()).apply {
                            failures.drop(1).forEach { addSuppressed(it) }
                        }
                        primaryFailure?.addSuppressed(cleanup) ?: throw cleanup
                    }
                }
            } finally {
                previousConfig?.let { Application.config = it }
                previousStorage?.let { Application.storageManager = it }
                previousManager?.let { Application.clientManager = it }
                previousTree?.let { Application.subTreeManager = it }
                previousHandlers?.let { Application.handlerRegistry = it }
                previousShardKeys?.let { Application.shardKeyGenerator = it }
                previousNode?.let { Application.nodeId = it }
                Application.metricsCollector = previousMetrics
                Application.isCluster = previousCluster
                Application.isSharding = previousSharding
            }
        }
    }

    private class Api(val vertx: Vertx, val apiPort: Int, val tcpPort: Int, val websocketPort: Int,
                      val configuration: JsonObject) {
        suspend fun deployApi(): String = withTimeout(15_000) {
            vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions()
                .setConfig(configuration.getJsonObject("api"))).coAwait()
        }

        suspend fun deployMain(): String = withTimeout(30_000) {
            vertx.deployVerticle(MainVerticle(), DeploymentOptions().setConfig(configuration)).coAwait()
        }

        suspend fun assertFailedDeployment(deployment: Result<String>) {
            assertTrue(deployment.isFailure, "Invalid API TLS configuration must fail deployment")
            assertNoSuppressedFailures(deployment.exceptionOrNull())
            assertTrue(deployment.exceptionOrNull() !is TimeoutCancellationException, "Failed deployment must roll back without hanging")
            assertTrue(vertx.deploymentIDs().isEmpty(), "Failed startup must drain all previously started broker services")
            assertPortsAvailable()
        }

        suspend fun assertPortsAvailable() = runInterruptible(Dispatchers.IO) {
            listOf(apiPort, tcpPort, websocketPort).forEach { port ->
                ServerSocket().use { it.bind(InetSocketAddress("127.0.0.1", port)) }
            }
        }
    }

    private fun nodeConfig(work: Path): IgniteConfiguration = IgniteConfiguration().apply {
        userAttributes = mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION)
        igniteInstanceName = "https-api-${UUID.randomUUID()}"
        localHost = "127.0.0.1"
        workDirectory = work.toString()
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
        val discoveryPort = freePort()
        discoverySpi = TcpDiscoverySpi().setLocalPort(discoveryPort).setLocalPortRange(0).setJoinTimeout(10_000)
            .setIpFinder(TcpDiscoveryVmIpFinder().setAddresses(listOf("127.0.0.1:$discoveryPort")))
        communicationSpi = TcpCommunicationSpi().setLocalPort(freePort()).setLocalPortRange(0)
        dataStorageConfiguration = DataStorageConfiguration().setDefaultDataRegionConfiguration(
            DataRegionConfiguration().setInitialSize(32L * 1024 * 1024).setMaxSize(256L * 1024 * 1024))
    }

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }
}

private fun assertNoSuppressedFailures(failure: Throwable?) {
    assertTrue(generateSequence(failure) { it.cause }.all { it.suppressed.isEmpty() },
        "An expected failure must not hide suppressed cleanup failures: ${failure?.stackTraceToString()}")
}
