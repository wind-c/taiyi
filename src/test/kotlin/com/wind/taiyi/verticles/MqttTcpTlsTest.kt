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
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.TimeoutCancellationException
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
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.junit.jupiter.params.provider.CsvSource
import java.io.DataInputStream
import java.io.EOFException
import java.net.InetSocketAddress
import java.net.BindException
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.nio.file.Files
import java.nio.file.Path
import java.security.UnrecoverableKeyException
import java.nio.file.StandardCopyOption
import java.util.UUID
import javax.net.ssl.SSLSocket
import javax.net.ssl.SSLException

class MqttTcpTlsTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun `trusted TLS client completes a real MQTT CONNECT on the configured TCP listener`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates) {
            deployConnection()
            val exchange = runCatching { tlsConnect(certificates, tcpPort) }

            assertTrue(exchange.isSuccess,
                "Configured TLS must accept a trusted, hostname-verified client: ${exchange.exceptionOrNull()}")
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), exchange.getOrThrow().acknowledgement,
                "The encrypted connection must reach the real MQTT broker and receive a successful CONNACK")
        }
    }

    @Test
    fun `required client authentication rejects a TLS client without a certificate`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trustStore = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val ssl = JsonObject().put("clientAuth", "REQUIRED")
            .put("trustStore", trustStore.toString()).put("trustStorePassword", TlsTestCertificates.PASSWORD)
        withBroker(certificates, ssl) {
            deployConnection()
            val exchange = runCatching { tlsConnect(certificates, tcpPort) }

            assertTrue(exchange.isFailure, "A client without a certificate must not receive a successful CONNACK")
            val failure = exchange.exceptionOrNull()
            assertTrue(failure is SSLException || failure is EOFException || failure is SocketException,
                "The listener must reject the TLS connection, rather than failing in the test fixture: $failure")
        }
    }

    @Test
    fun `required client authentication without an explicit trust store fails deployment`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, JsonObject().put("clientAuth", "REQUIRED")) {
            val deployment = runCatching { deployConnection() }

            assertTrue(deployment.isFailure,
                "REQUIRED client authentication needs an explicit broker trust store, not the JVM defaults")
            assertEquals(1, vertx.deploymentIDs().size, "Only the session service may remain after failed deployment")
            assertPortsAvailable()
        }
    }

    @Test
    fun `a certificate store without a private key cannot start the TLS listener`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val certificateOnly = runInterruptible(Dispatchers.IO) { certificates.certificateOnlyServerStore() }
        withBroker(certificates, JsonObject().put("keyStore", certificateOnly.toString())) {
            val deployment = runCatching { deployConnection() }

            assertTrue(deployment.isFailure,
                "A certificate-only key store cannot provide the server identity required for TLS")
            assertEquals(1, vertx.deploymentIDs().size, "Only the session service may remain after failed deployment")
            assertPortsAvailable()
        }
    }

    @Test
    fun `configured TLS 1_2 protocol excludes TLS 1_3 while accepting TLS 1_2`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, JsonObject().put("enabledProtocols", JsonArray(listOf("TLSv1.2")))) {
            deployConnection()

            val excluded = runCatching { tlsConnect(certificates, tcpPort, listOf("TLSv1.3")) }
            assertTrue(excluded.isFailure, "A TLS 1.2-only listener must reject a TLS 1.3-only client")
            val failure = excluded.exceptionOrNull()
            assertTrue(failure is SSLException || failure is EOFException || failure is SocketException,
                "The excluded protocol must fail at the TLS connection boundary: $failure")

            val accepted = tlsConnect(certificates, tcpPort, listOf("TLSv1.2"))
            assertEquals("TLSv1.2", accepted.protocol, "The independent JDK client must negotiate exactly TLS 1.2")
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), accepted.acknowledgement)
        }
    }

    @Test
    fun `configured cipher suite excludes other TLS 1_2 ciphers while accepting the configured cipher`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val configuredCipher = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"
        val excludedCipher = "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"
        val ssl = JsonObject().put("enabledProtocols", JsonArray(listOf("TLSv1.2")))
            .put("enabledCipherSuites", JsonArray(listOf(configuredCipher)))
        withBroker(certificates, ssl) {
            deployConnection()

            val excluded = runCatching {
                tlsConnect(certificates, tcpPort, listOf("TLSv1.2"), listOf(excludedCipher))
            }
            assertTrue(excluded.isFailure, "A client offering only an excluded cipher must not receive CONNACK")
            val failure = excluded.exceptionOrNull()
            assertTrue(failure is SSLException || failure is EOFException || failure is SocketException,
                "The excluded cipher must fail at the TLS connection boundary: $failure")

            val accepted = tlsConnect(certificates, tcpPort, listOf("TLSv1.2"), listOf(configuredCipher))
            assertEquals("TLSv1.2", accepted.protocol)
            assertEquals(configuredCipher, accepted.cipherSuite, "The independent JDK client must negotiate the configured cipher")
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), accepted.acknowledgement)
        }
    }

    @ParameterizedTest(name = "{0} rejects a mixed known and unknown name")
    @ValueSource(strings = ["enabledProtocols", "enabledCipherSuites"])
    fun `unknown TLS policy entries fail deployment instead of being silently ignored`(field: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val values = when (field) {
            "enabledProtocols" -> listOf("TLSv1.2", "TLSv9.9")
            else -> listOf("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256", "UNKNOWN_CIPHER")
        }
        withBroker(certificates, JsonObject().put(field, JsonArray(values))) {
            val deployment = runCatching { deployConnection() }

            assertTrue(deployment.isFailure, "$field must reject every unknown name instead of weakening the configured policy")
            assertEquals(1, vertx.deploymentIDs().size, "Only the session service may remain after failed deployment")
            assertPortsAvailable()
        }
    }

    @Test
    fun `required client authentication with an empty trust store fails deployment`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val emptyTrust = runInterruptible(Dispatchers.IO) { certificates.emptyTrustStore() }
        val ssl = JsonObject().put("clientAuth", "REQUIRED").put("trustStore", emptyTrust.toString())
            .put("trustStorePassword", TlsTestCertificates.PASSWORD)
        withBroker(certificates, ssl) {
            val deployment = runCatching { deployConnection() }

            assertTrue(deployment.isFailure,
                "A client-authenticated listener needs an explicit trust store containing a certificate")
            assertEquals(1, vertx.deploymentIDs().size, "Only the session service may remain after failed deployment")
            assertPortsAvailable()
        }
    }

    @ParameterizedTest(name = "{0} accepts {1} client identity")
    @CsvSource("REQUIRED,TRUSTED", "REQUEST,NONE", "REQUEST,TRUSTED")
    fun `client authentication accepts the configured valid client identities`(mode: String, identity: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trustStore = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.valueOf(identity))
        }
        val ssl = JsonObject().put("clientAuth", mode).put("trustStore", trustStore.toString())
            .put("trustStorePassword", TlsTestCertificates.PASSWORD)
        withBroker(certificates, ssl) {
            deployConnection()

            val accepted = tlsConnect(certificates, tcpPort, protocols = listOf("TLSv1.2"), client = client)

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), accepted.acknowledgement)
            if (identity == "TRUSTED") assertCertificateWasSelected(client)
        }
    }

    @ParameterizedTest(name = "{0} rejects a submitted foreign client certificate")
    @ValueSource(strings = ["REQUIRED", "REQUEST"])
    fun `client authentication rejects an actually submitted untrusted client certificate`(mode: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trustStore = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.FOREIGN)
        }
        val ssl = JsonObject().put("clientAuth", mode).put("trustStore", trustStore.toString())
            .put("trustStorePassword", TlsTestCertificates.PASSWORD)
        withBroker(certificates, ssl) {
            deployConnection()

            val rejected = runCatching {
                tlsConnect(certificates, tcpPort, protocols = listOf("TLSv1.2"), client = client)
            }

            assertRejected(rejected)
            assertCertificateWasSelected(client)
        }
    }

    @Test
    fun `required client authentication rejects a trusted certificate signed using the wrong private key`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trustStore = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.WRONG_KEY)
        }
        val ssl = JsonObject().put("clientAuth", "REQUIRED").put("trustStore", trustStore.toString())
            .put("trustStorePassword", TlsTestCertificates.PASSWORD)
        withBroker(certificates, ssl) {
            deployConnection()

            val rejected = runCatching {
                tlsConnect(certificates, tcpPort, protocols = listOf("TLSv1.2"), client = client)
            }

            assertRejected(rejected)
            assertCertificateWasSelected(client)
        }
    }

    @ParameterizedTest(name = "client rejects {0}")
    @ValueSource(strings = ["untrusted-server", "hostname-mismatch"])
    fun `the independent client verifies server trust and hostname`(condition: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(trustServer = condition != "untrusted-server")
        }
        withBroker(certificates) {
            deployConnection()

            val rejected = runCatching {
                tlsConnect(certificates, tcpPort, client = client,
                    serverName = if (condition == "hostname-mismatch") "wrong-host.invalid" else "localhost")
            }

            assertRejected(rejected)
        }
    }

    @Test
    fun `a TLS TCP listener rejects plaintext MQTT instead of returning CONNACK`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates) {
            deployConnection()

            assertRejected(runCatching { plainConnect(tcpPort) })
        }
    }

    @Test
    fun `disabled TLS preserves plaintext MQTT despite unusable TLS-only configuration`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val disabled = JsonObject().put("enabled", false)
            .put("keyStore", directory.resolve("missing-key-store").toString()).put("keyStorePassword", "wrong-password")
            .put("trustStore", directory.resolve("missing-trust-store").toString()).put("trustStorePassword", "wrong-password")
            .put("clientAuth", "UNKNOWN_AUTH").put("enabledProtocols", JsonArray(listOf("TLSv9.9")))
            .put("enabledCipherSuites", JsonArray(listOf("UNKNOWN_CIPHER")))
        withBroker(certificates, disabled) {
            deployConnection()

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), plainConnect(tcpPort),
                "Disabled TLS must neither read key files nor validate options belonging only to TLS")
        }
    }

    @ParameterizedTest(name = "{0} content loads from an unrelated suffix through a {1} path")
    @CsvSource("JKS,absolute", "JKS,relative", "PKCS12,absolute", "PKCS12,relative")
    fun `key store format is discovered from content for relative and absolute file paths`(type: String, pathType: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val path = runInterruptible(Dispatchers.IO) { certificates.serverStoreAs(type) }
        // A relative source must be on the working directory's volume, even when TEMP is on another drive.
        val relativeCopy = if (pathType == "relative") Path.of("").toAbsolutePath()
            .resolve(".taiyi-tls-${UUID.randomUUID()}.data") else null
        var primaryFailure: Throwable? = null
        try {
            if (relativeCopy != null) runInterruptible(Dispatchers.IO) {
                Files.copy(path, relativeCopy, StandardCopyOption.REPLACE_EXISTING)
            }
            val configuredPath = if (relativeCopy != null) Path.of("").toAbsolutePath().relativize(relativeCopy).toString()
                else path.toAbsolutePath().toString()
            withBroker(certificates, JsonObject().put("keyStore", configuredPath)) {
                deployConnection()

                assertEquals(listOf(0x20, 0x02, 0x00, 0x00), tlsConnect(certificates, tcpPort).acknowledgement)
            }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            if (relativeCopy != null) withContext(NonCancellable) {
                runCatching { runInterruptible(Dispatchers.IO) { Files.deleteIfExists(relativeCopy) } }
                    .onFailure { cleanup -> primaryFailure?.addSuppressed(cleanup) ?: throw cleanup }
            }
        }
    }

    @ParameterizedTest(name = "invalid TLS source {0} fails without listeners")
    @ValueSource(strings = ["missing-key-store", "malformed-key-store", "wrong-key-password",
        "missing-trust-store", "wrong-trust-password", "unknown-client-auth"])
    fun `unusable TLS material and invalid client authentication fail deployment`(condition: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val invalid = runInterruptible(Dispatchers.IO) {
            when (condition) {
                "missing-key-store" -> JsonObject().put("keyStore", directory.resolve("missing.jks").toString())
                "malformed-key-store" -> {
                    val malformed = directory.resolve("malformed.jks")
                    Files.writeString(malformed, "This is not a Java key store")
                    JsonObject().put("keyStore", malformed.toString())
                }
                "wrong-key-password" -> JsonObject().put("keyStorePassword", "wrong-password")
                "missing-trust-store" -> JsonObject().put("clientAuth", "REQUIRED")
                    .put("trustStore", directory.resolve("missing-trust.jks").toString())
                    .put("trustStorePassword", TlsTestCertificates.PASSWORD)
                "wrong-trust-password" -> JsonObject().put("clientAuth", "REQUIRED")
                    .put("trustStore", certificates.clientAuthenticationTrustStore().toString())
                    .put("trustStorePassword", "wrong-password")
                else -> JsonObject().put("clientAuth", "UNKNOWN_AUTH")
            }
        }
        withBroker(certificates, invalid) {
            assertFailedDeployment(runCatching { deployConnection() })
        }
    }

    @ParameterizedTest(name = "empty TLS policy retains default negotiation for {0}")
    @ValueSource(strings = ["TLSv1.2", "TLSv1.3"])
    fun `empty protocol and cipher lists preserve the engine defaults`(protocol: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val ssl = JsonObject().put("enabledProtocols", JsonArray()).put("enabledCipherSuites", JsonArray())
        withBroker(certificates, ssl) {
            deployConnection()

            val accepted = tlsConnect(certificates, tcpPort, protocols = listOf(protocol))

            assertEquals(protocol, accepted.protocol)
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), accepted.acknowledgement)
            assertTrue(accepted.cipherSuite.isNotBlank())
        }
    }

    @Test
    fun `Main rolls back previously started services when MQTT TLS identity loading fails`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, JsonObject().put("keyStorePassword", "wrong-password"), startSession = false) {
            val deployment = runCatching {
                withTimeout(30_000) {
                    vertx.deployVerticle(MainVerticle(), DeploymentOptions().setConfig(configuration)).coAwait()
                }
            }

            assertTrue(deployment.isFailure, "Main cannot report success when the MQTT TLS identity is unusable")
            assertTrue(deployment.exceptionOrNull() !is TimeoutCancellationException, "Rollback must complete rather than hang")
            assertTrue(generateSequence(deployment.exceptionOrNull()) { it.cause }.any { it is UnrecoverableKeyException },
                "Main must reach the TLS identity loader and fail on the configured key password")
            assertTrue(vertx.deploymentIDs().isEmpty(), "Main must drain its previously started Session and Rules services")
            assertPortsAvailable()
        }
    }

    @Test
    fun `a later WebSocket bind failure closes the already started TLS TCP listener`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates) {
            ServerSocket().use { conflict ->
                runInterruptible(Dispatchers.IO) { conflict.bind(InetSocketAddress("127.0.0.1", websocketPort)) }
                val deployment = runCatching { deployConnection() }

                assertTrue(deployment.isFailure)
                val failure = requireNotNull(deployment.exceptionOrNull())
                assertNoTimeoutOrCleanupFailure(failure)
                assertTrue(generateSequence(failure) { it.cause }.any { it is BindException },
                    "The valid TLS listener must reach the later WebSocket bind failure")
                assertEquals(1, vertx.deploymentIDs().size)
                assertPortAvailable(tcpPort)
            }
            assertPortsAvailable()
        }
    }

    @Test
    fun `TLS MQTT can undeploy and redeploy without retaining listeners or accepted clients`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates) {
            val first = deployConnection()
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), tlsConnect(certificates, tcpPort).acknowledgement)

            withTimeout(15_000) { vertx.undeploy(first).coAwait() }
            assertPortsAvailable()
            val second = deployConnection()

            assertTrue(first != second)
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), tlsConnect(certificates, tcpPort).acknowledgement)
            assertEquals(2, vertx.deploymentIDs().size)
        }
    }

    private fun assertCertificateWasSelected(client: TlsTestCertificates.ClientContext) {
        assertTrue(client.certificateSelections.get() > 0, "The JDK key manager must select the explicit client certificate")
        assertTrue(client.certificateChainReads.get() > 0, "The JDK handshake must obtain the actual certificate chain")
    }

    private fun assertNoTimeoutOrCleanupFailure(failure: Throwable) {
        val causes = generateSequence(failure) { it.cause }.toList()
        assertTrue(causes.all { it.suppressed.isEmpty() },
            "An expected rejection must not hide a suppressed cleanup failure: $failure")
        assertTrue(causes.none { it is java.net.SocketTimeoutException || it is java.util.concurrent.TimeoutException ||
            it is kotlinx.coroutines.TimeoutCancellationException },
            "A timeout cannot establish an actual TLS rejection: $failure")
    }

    private fun assertRejected(exchange: Result<*>) {
        assertTrue(exchange.isFailure, "A rejected connection must not receive successful CONNACK")
        val failure = requireNotNull(exchange.exceptionOrNull())
        assertNoTimeoutOrCleanupFailure(failure)
        assertTrue(failure is SSLException || failure is EOFException || failure is SocketException,
            "Rejection must occur at the real connection boundary, rather than in the fixture: $failure")
    }

    private data class TlsExchange(val acknowledgement: List<Int>, val protocol: String, val cipherSuite: String)

    private suspend fun tlsConnect(certificates: TlsTestCertificates, tcpPort: Int,
                                   protocols: List<String> = emptyList(), ciphers: List<String> = emptyList(),
                                   client: TlsTestCertificates.ClientContext? = null,
                                   serverName: String = "localhost"): TlsExchange =
        runInterruptible(Dispatchers.IO) {
            val context = client?.context ?: certificates.trustedClientContext()
            Socket().use { transport ->
                transport.connect(InetSocketAddress("127.0.0.1", tcpPort), 5_000)
                (context.socketFactory.createSocket(transport, serverName, tcpPort, true) as SSLSocket).use { socket ->
                    socket.soTimeout = 5_000
                    socket.sslParameters = socket.sslParameters.apply { endpointIdentificationAlgorithm = "HTTPS" }
                    if (protocols.isNotEmpty()) socket.enabledProtocols = protocols.toTypedArray()
                    if (ciphers.isNotEmpty()) socket.enabledCipherSuites = ciphers.toTypedArray()
                    socket.startHandshake()
                    val acknowledgement = mqttConnect(socket)
                    TlsExchange(acknowledgement, socket.session.protocol, socket.session.cipherSuite)
                }
            }
        }

    private suspend fun plainConnect(tcpPort: Int): List<Int> = runInterruptible(Dispatchers.IO) {
        Socket().use { socket ->
            socket.soTimeout = 5_000
            socket.connect(InetSocketAddress("127.0.0.1", tcpPort), 5_000)
            mqttConnect(socket)
        }
    }

    private fun mqttConnect(socket: Socket): List<Int> {
        socket.outputStream.write(connectPacket("trusted-tls-client"))
        val input = DataInputStream(socket.inputStream)
        val acknowledgement = List(4) { input.readUnsignedByte() }
        socket.outputStream.write(byteArrayOf(0xE0.toByte(), 0))
        return acknowledgement
    }

    private suspend fun withBroker(certificates: TlsTestCertificates, sslOverrides: JsonObject = JsonObject(),
                                   startSession: Boolean = true,
                                   test: suspend Broker.() -> Unit) {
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
            val started = runInterruptible(Dispatchers.IO) { Ignition.start(nodeConfig(work)).also { ignite = it } }
            val storage = runInterruptible(Dispatchers.IO) {
                IgniteStorageManager(started, CacheConfigurations.fromJson(JsonObject()))
            }
            val tcpPort = freePort()
            val websocketPort = freePort()
            val configuration = JsonObject().put("mqtt", JsonObject()
                .put("allowAnonymous", true).put("checkAuthorization", false)
                .put("connectionTimeout", 10_000)
                .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", tcpPort)
                    .put("ssl", JsonObject().put("enabled", true)
                        .put("keyStore", certificates.serverKeyStore.toString())
                        .put("keyStorePassword", TlsTestCertificates.PASSWORD).mergeIn(sslOverrides)))
                .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", websocketPort)))
                .put("api", JsonObject().put("port", 0).put("jwt", JsonObject().put("secret", "tls-main-test-secret")))
            val config = TaiyiConfig.fromJson(configuration)
            val manager = ClientManager(config.mqtt)
            Application.config = config
            Application.storageManager = storage
            Application.clientManager = manager
            Application.subTreeManager = SubscriptionTreeManager(storage)
            Application.handlerRegistry = HandlerRegistry()
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.nodeId = "mqtt-tcp-tls-test"
            Application.metricsCollector = null
            Application.isCluster = false
            Application.isSharding = false
            if (startSession) withTimeout(15_000) {
                vertx.deployVerticle(SessionMaintainVerticle(manager, storage)).coAwait()
            }
            Broker(vertx, tcpPort, websocketPort, configuration).test()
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
                        val cleanup = IllegalStateException("TLS broker test cleanup failed", failures.first()).apply {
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

    private class Broker(val vertx: Vertx, val tcpPort: Int, val websocketPort: Int, val configuration: JsonObject) {
        suspend fun deployConnection(): String = withTimeout(15_000) {
            vertx.deployVerticle(ConnectionVerticle()).coAwait()
        }

        suspend fun assertFailedDeployment(deployment: Result<String>) {
            assertTrue(deployment.isFailure, "Invalid TLS configuration must fail deployment")
            assertTrue(deployment.exceptionOrNull() !is TimeoutCancellationException, "Invalid TLS must fail without hanging")
            assertEquals(1, vertx.deploymentIDs().size)
            assertPortsAvailable()
        }

        suspend fun assertPortsAvailable() {
            assertPortAvailable(tcpPort)
            assertPortAvailable(websocketPort)
        }

        suspend fun assertPortAvailable(port: Int) = runInterruptible(Dispatchers.IO) {
            ServerSocket().use { it.bind(InetSocketAddress("127.0.0.1", port)) }
        }
    }

    private fun nodeConfig(work: Path): IgniteConfiguration = IgniteConfiguration().apply {
        userAttributes = mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION)
        igniteInstanceName = "mqtt-tcp-tls-${UUID.randomUUID()}"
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

    private fun connectPacket(clientId: String): ByteArray {
        val id = clientId.toByteArray(Charsets.UTF_8)
        val variableHeader = byteArrayOf(0, 4, 'M'.code.toByte(), 'Q'.code.toByte(), 'T'.code.toByte(),
            'T'.code.toByte(), 4, 2, 0, 60)
        return byteArrayOf(0x10, (variableHeader.size + 2 + id.size).toByte()) + variableHeader +
            byteArrayOf(0, id.size.toByte()) + id
    }

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }
}
