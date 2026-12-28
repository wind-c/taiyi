package com.wind.taiyi.verticles

import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.SslConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.support.TlsTestCertificates
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.utils.configureTls
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import io.vertx.mqtt.impl.PathAwareMqttServer
import io.vertx.mqtt.messages.codes.MqttDisconnectReasonCode
import io.netty.handler.codec.TooLongFrameException
import io.netty.handler.codec.mqtt.MqttProperties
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
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.io.IOException
import java.net.BindException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.net.SocketTimeoutException
import java.nio.file.Files
import java.nio.file.Path
import java.security.UnrecoverableKeyException
import java.util.UUID

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpTimeoutException
import java.net.http.WebSocket
import java.net.http.WebSocketHandshakeException
import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.CompletionStage
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeoutException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import javax.net.ssl.SSLException

class MqttWebSocketTlsTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest(name = "WebSocket TLS={0} retains every publication after a dense multi-frame burst")
    @ValueSource(booleans = [false, true])
    fun `dense WebSocket publication bursts preserve delivery and keep the same connection usable`(secure: Boolean) = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, JsonObject().put("enabled", secure)) {
            deployConnection()
            withWebSocketClient(certificates, websocketPort, secure = secure) { socket, listener ->
                assertEquals(listOf(0x20, 0x02, 0x00, 0x00), mqttConnect(socket, listener))
                Socket().use { subscriber ->
                    subscriber.soTimeout = 10_000
                    subscriber.connect(InetSocketAddress("127.0.0.1", tcpPort), 5_000)
                    val input = DataInputStream(subscriber.inputStream)
                    subscriber.outputStream.write(connectPacket("websocket-burst-subscriber"))
                    assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                        input.readNBytes(4).map { it.toInt() and 0xFF })
                    subscriber.outputStream.write(byteArrayOf(0x82.toByte(), 6, 0, 7, 0, 1, 't'.code.toByte(), 0))
                    assertEquals(listOf(0x90, 3, 0, 7, 0),
                        input.readNBytes(5).map { it.toInt() and 0xFF }, "The real subscription must be committed before the burst")

                    // More than the former 10,000-event channel capacity on one MQTT
                    // connection, split across real WebSocket binary messages.
                    val publicationCount = 12_000
                    val prefix = byteArrayOf(0x30, 7, 0, 1, 't'.code.toByte())
                    for (first in 0 until publicationCount step 256) {
                        val last = minOf(first + 256, publicationCount)
                        val frame = ByteBuffer.allocate((last - first) * 9)
                        for (sequence in first until last) frame.put(prefix).putInt(sequence)
                        frame.flip()
                        socket.sendBinary(frame, true).get(5, TimeUnit.SECONDS)
                    }
                    repeat(publicationCount) { sequence ->
                        assertEquals(0x30, input.readUnsignedByte(), "Every delivery must remain QoS 0")
                        assertEquals(7, input.readUnsignedByte())
                        assertEquals("t", input.readUTF())
                        assertEquals(sequence, input.readInt(), "The complete burst must arrive once and in order")
                    }
                    socket.sendBinary(ByteBuffer.wrap(byteArrayOf(0xC0.toByte(), 0)), true).get(5, TimeUnit.SECONDS)
                    assertEquals(listOf(0xD0, 0), listener.followingPacket.get(5, TimeUnit.SECONDS),
                        "The same WebSocket MQTT connection must remain usable after the complete burst")
                }
            }
        }
    }

    @Test
    fun `configured custom WebSocket path carries a real MQTT CONNECT`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, websocketPath = "/secure-mqtt") {
            deployConnection()

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, websocketPort, requestTarget = "/secure-mqtt"))
        }
    }

    @ParameterizedTest(name = "custom WebSocket path rejects {0} with HTTP 404")
    @ValueSource(strings = ["/mqtt", "/secure-mqtt-extra", "/secure-mqtt/child", "/secure-mqtt/"])
    fun `configured custom WebSocket path rejects old similar and nested paths`(requestTarget: String) = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, websocketPath = "/secure-mqtt") {
            deployConnection()

            assertUpgradeNotFound(runCatching {
                websocketConnect(certificates, websocketPort, requestTarget = requestTarget)
            })
        }
    }

    @Test
    fun `configured custom WebSocket path accepts a query while carrying MQTT`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, websocketPath = "/secure-mqtt") {
            deployConnection()

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), websocketConnect(certificates, websocketPort,
                requestTarget = "/secure-mqtt?client=probe&mode=secure"))
        }
    }

    @Test
    fun `invalid WebSocket raw path fails direct deployment and releases both listeners`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, startSession = false, websocketPath = "/mqtt?query") {
            val deployment = runCatching { deployConnection() }

            assertTrue(deployment.isFailure, "A configured WebSocket raw path must not contain a query")
            val failure = requireNotNull(deployment.exceptionOrNull())
            assertNoTimeoutOrCleanupFailure(failure)
            assertTrue(generateSequence(failure) { it.cause }.any {
                it is IllegalArgumentException && it.message.orEmpty().contains("mqtt.websocket.path")
            }, "Invalid direct deployment must identify mqtt.websocket.path")
            assertTrue(vertx.deploymentIDs().isEmpty(), "Invalid direct deployment must not leave a Connection owner")
            assertPortsAvailable()
        }
    }

    @Test
    fun `trusted WSS client completes a real MQTT CONNECT on the configured WebSocket listener`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates) {
            deployConnection()
            val exchange = runCatching { websocketConnect(certificates, websocketPort) }

            assertTrue(exchange.isSuccess,
                "Configured WSS must accept a trusted, hostname-verified client: ${exchange.exceptionOrNull()}")
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), exchange.getOrThrow(),
                "The encrypted WebSocket must carry MQTT CONNECT to the broker and return successful CONNACK")
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), plainTcpConnect(tcpPort),
                "Enabling WSS must leave the separately configured plain TCP listener usable")
        }
    }

    @ParameterizedTest(name = "{0} accepts {1} over WSS")
    @CsvSource("REQUIRED,TRUSTED", "REQUEST,NONE", "REQUEST,TRUSTED")
    fun `WebSocket client authentication accepts the configured valid identities`(mode: String, identity: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trust = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.valueOf(identity))
        }
        withBroker(certificates, clientAuthentication(mode, trust)) {
            deployConnection()

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, websocketPort, client = client, protocols = listOf("TLSv1.2")))
            if (identity == "TRUSTED") assertCertificateWasSelected(client)
        }
    }

    @Test
    fun `required WebSocket client authentication rejects a client without a certificate`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trust = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) { certificates.clientContext(TlsTestCertificates.ClientIdentity.NONE) }
        withBroker(certificates, clientAuthentication("REQUIRED", trust)) {
            deployConnection()

            assertRejected(runCatching { websocketConnect(certificates, websocketPort, client = client) })
        }
    }

    @Test
    fun `custom WebSocket path preserves required mutual TLS and recovers after a missing client certificate`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trust = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val trusted = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.TRUSTED)
        }
        val anonymous = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.NONE)
        }
        withBroker(certificates, clientAuthentication("REQUIRED", trust), websocketPath = "/secure-mqtt") {
            deployConnection()

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), websocketConnect(certificates, websocketPort,
                client = trusted, protocols = listOf("TLSv1.2"), requestTarget = "/secure-mqtt"))
            assertCertificateWasSelected(trusted)

            val rejection = runCatching {
                websocketConnect(certificates, websocketPort, client = anonymous,
                    protocols = listOf("TLSv1.2"), requestTarget = "/secure-mqtt")
            }
            assertRejected(rejection)
            val failure = requireNotNull(rejection.exceptionOrNull())
            assertNoTimeoutOrCleanupFailure(failure)
            assertTrue(generateSequence(failure) { it.cause }.any { it is SSLException },
                "The missing client certificate must produce an actual TLS rejection")
            assertTrue(generateSequence(failure) { it.cause }.none { it is WebSocketHandshakeException },
                "The missing client certificate must fail TLS before an HTTP upgrade response")

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), websocketConnect(certificates, websocketPort,
                client = trusted, protocols = listOf("TLSv1.2"), requestTarget = "/secure-mqtt"))
        }
    }

    @ParameterizedTest(name = "{0} rejects a submitted foreign client certificate over WSS")
    @ValueSource(strings = ["REQUIRED", "REQUEST"])
    fun `WebSocket client authentication rejects an actually submitted untrusted certificate`(mode: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trust = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.FOREIGN)
        }
        withBroker(certificates, clientAuthentication(mode, trust)) {
            deployConnection()

            assertRejected(runCatching {
                websocketConnect(certificates, websocketPort, client = client, protocols = listOf("TLSv1.2"))
            })
            assertCertificateWasSelected(client)
        }
    }

    @Test
    fun `required WebSocket authentication rejects a trusted certificate with the wrong private key`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val trust = runInterruptible(Dispatchers.IO) { certificates.clientAuthenticationTrustStore() }
        val client = runInterruptible(Dispatchers.IO) {
            certificates.clientContext(TlsTestCertificates.ClientIdentity.WRONG_KEY)
        }
        withBroker(certificates, clientAuthentication("REQUIRED", trust)) {
            deployConnection()

            assertRejected(runCatching {
                websocketConnect(certificates, websocketPort, client = client, protocols = listOf("TLSv1.2"))
            })
            assertCertificateWasSelected(client)
        }
    }

    @Test
    fun `independent WSS client rejects a server certificate it does not trust`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val client = runInterruptible(Dispatchers.IO) { certificates.clientContext(trustServer = false) }
        withBroker(certificates) {
            deployConnection()

            assertRejected(runCatching { websocketConnect(certificates, websocketPort, client = client) })
        }
    }

    @Test
    fun `enabled WebSocket TLS rejects a plaintext WebSocket MQTT connection`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates) {
            deployConnection()

            assertRejected(runCatching { websocketConnect(certificates, websocketPort, secure = false) })
        }
    }

    @Test
    fun `disabled WebSocket TLS ignores unusable TLS options and retains plaintext MQTT`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val disabled = JsonObject().put("enabled", false)
            .put("keyStore", directory.resolve("missing-key-store").toString()).put("keyStorePassword", "wrong-password")
            .put("trustStore", directory.resolve("missing-trust-store").toString()).put("trustStorePassword", "wrong-password")
            .put("clientAuth", "UNKNOWN_AUTH").put("enabledProtocols", JsonArray(listOf("TLSv9.9")))
            .put("enabledCipherSuites", JsonArray(listOf("UNKNOWN_CIPHER")))
        withBroker(certificates, disabled) {
            deployConnection()

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), websocketConnect(certificates, websocketPort, secure = false))
        }
    }

    @Test
    fun `WebSocket TLS loads PKCS12 identity content from an unrelated file suffix`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val keyStore = runInterruptible(Dispatchers.IO) { certificates.serverStoreAs("PKCS12") }
        withBroker(certificates, JsonObject().put("keyStore", keyStore.toString())) {
            deployConnection()

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), websocketConnect(certificates, websocketPort))
        }
    }

    @Test
    fun `WebSocket TLS protocol policy accepts TLS 1_2 and excludes TLS 1_3`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, JsonObject().put("enabledProtocols", JsonArray(listOf("TLSv1.2")))) {
            deployConnection()

            assertRejected(runCatching { websocketConnect(certificates, websocketPort, protocols = listOf("TLSv1.3")) })
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, websocketPort, protocols = listOf("TLSv1.2")))
        }
    }

    @Test
    fun `WebSocket TLS cipher policy accepts its configured cipher and excludes another cipher`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val allowed = "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"
        val excluded = "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"
        val ssl = JsonObject().put("enabledProtocols", JsonArray(listOf("TLSv1.2")))
            .put("enabledCipherSuites", JsonArray(listOf(allowed)))
        withBroker(certificates, ssl) {
            deployConnection()

            assertRejected(runCatching {
                websocketConnect(certificates, websocketPort, protocols = listOf("TLSv1.2"), ciphers = listOf(excluded))
            })
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, websocketPort, protocols = listOf("TLSv1.2"), ciphers = listOf(allowed)))
        }
    }

    @ParameterizedTest(name = "WebSocket TLS {0} fails and rolls back both listeners")
    @ValueSource(strings = ["wrong-key-password", "certificate-only", "required-without-trust", "unknown-protocol"])
    fun `invalid WebSocket TLS configuration closes the previously started plain TCP listener`(condition: String) = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val invalid = runInterruptible(Dispatchers.IO) {
            when (condition) {
                "wrong-key-password" -> JsonObject().put("keyStorePassword", "wrong-password")
                "certificate-only" -> JsonObject().put("keyStore", certificates.certificateOnlyServerStore().toString())
                "required-without-trust" -> JsonObject().put("clientAuth", "REQUIRED")
                else -> JsonObject().put("enabledProtocols", JsonArray(listOf("TLSv1.2", "TLSv9.9")))
            }
        }
        withBroker(certificates, invalid) {
            val deployment = runCatching { deployConnection() }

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
    fun `Main rolls back prior services when WebSocket TLS identity loading fails after TCP startup`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, JsonObject().put("keyStorePassword", "wrong-password"), startSession = false) {
            val deployment = runCatching {
                withTimeout(30_000) {
                    vertx.deployVerticle(MainVerticle(), DeploymentOptions().setConfig(configuration)).coAwait()
                }
            }

            assertTrue(deployment.isFailure, "Main must fail when the WebSocket TLS identity cannot be loaded")
            assertTrue(deployment.exceptionOrNull() !is TimeoutCancellationException, "Rollback must finish without hanging")
            assertTrue(generateSequence(deployment.exceptionOrNull()) { it.cause }.any { it is UnrecoverableKeyException },
                "Main must reach the WebSocket TLS loader and fail on the configured identity password")
            assertTrue(vertx.deploymentIDs().isEmpty(), "Main must drain the previously deployed Session and Rules services")
            assertPortsAvailable()
        }
    }

    @Test
    fun `WebSocket TLS bind failure closes the previously started plain TCP listener`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates) {
            ServerSocket().use { conflict ->
                runInterruptible(Dispatchers.IO) { conflict.bind(InetSocketAddress("127.0.0.1", websocketPort)) }
                val deployment = runCatching { deployConnection() }

                assertTrue(deployment.isFailure)
                assertTrue(generateSequence(deployment.exceptionOrNull()) { it.cause }.any { it is BindException },
                    "Valid WebSocket TLS must reach the later listener bind before failing")
                assertEquals(1, vertx.deploymentIDs().size)
                assertPortAvailable(tcpPort)
            }
            assertPortsAvailable()
        }
    }

    @Test
    fun `WebSocket TLS undeploy and redeploy releases listeners and accepted clients`() = runBlocking {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates) {
            val first = deployConnection()
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), websocketConnect(certificates, websocketPort))

            withTimeout(15_000) { vertx.undeploy(first).coAwait() }
            assertPortsAvailable()
            val second = deployConnection()

            assertTrue(first != second)
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), websocketConnect(certificates, websocketPort))
            assertEquals(2, vertx.deploymentIDs().size)
        }
    }

    @Test
    fun `custom WebSocket path survives undeploy and redeploy on the same ports`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, websocketPath = "/secure-mqtt") {
            val first = deployConnection()
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, websocketPort, requestTarget = "/secure-mqtt"))

            withTimeout(15_000) { vertx.undeploy(first).coAwait() }
            assertPortsAvailable()
            val second = deployConnection()

            assertTrue(first != second)
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, websocketPort, requestTarget = "/secure-mqtt"))
            assertEquals(2, vertx.deploymentIDs().size)
        }
    }

    @Test
    fun `custom WebSocket path shared listeners remain usable until their last deployment stops`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withBroker(certificates, websocketPath = "/secure-mqtt") {
            val first = deployConnection()
            val second = deployConnection()
            assertEquals(3, vertx.deploymentIDs().size)
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, websocketPort, requestTarget = "/secure-mqtt"))

            withTimeout(15_000) { vertx.undeploy(first).coAwait() }
            assertTrue(second in vertx.deploymentIDs(), "Stopping one Connection must retain the other owner")
            assertEquals(2, vertx.deploymentIDs().size)
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, websocketPort, requestTarget = "/secure-mqtt"))

            withTimeout(15_000) { vertx.undeploy(second).coAwait() }
            assertEquals(1, vertx.deploymentIDs().size)
            assertPortsAvailable()
        }
    }

    @Test
    fun `custom WebSocket transport preserves endpoint request and socket metadata`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val probe = UUID.randomUUID().toString()
        val observed = CompletableFuture<EndpointMetadata>()
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt") { endpoint ->
                observed.complete(EndpointMetadata(endpoint.httpRequestURI(), endpoint.httpHeaders().get("X-Taiyi-Probe"),
                    endpoint.remoteAddress().host(), endpoint.remoteAddress().port(), endpoint.localAddress().port(),
                    endpoint.isSsl(), endpoint.sslSession() != null))
                endpoint.accept(false)
            }
            val target = "/secure-mqtt?probe=1&source=independent"

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), websocketConnect(certificates, server.actualPort(),
                requestTarget = target, headers = mapOf("X-Taiyi-Probe" to probe)))
            val metadata = runInterruptible(Dispatchers.IO) { observed.get(5, TimeUnit.SECONDS) }
            assertEquals(target, metadata.requestUri)
            assertEquals(probe, metadata.probeHeader)
            assertEquals("127.0.0.1", metadata.remoteHost)
            assertTrue(metadata.remotePort in 1..65535, "The endpoint must retain a real peer port")
            assertEquals(server.actualPort(), metadata.localPort)
            assertTrue(metadata.secure, "The endpoint must retain its WSS identity")
            assertTrue(metadata.hasSslSession, "The endpoint must expose its real TLS session")
        }
    }

    @Test
    fun `custom WebSocket transport enforces its frame limit before client cleanup`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val accepted = CompletableFuture<Int>()
        val publicationCount = AtomicInteger()
        withWebSocketTransport { vertx ->
            val options = MqttServerOptions().setMaxMessageSize(1024).apply { setWebSocketMaxFrameSize(128) }
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt", options) { endpoint ->
                endpoint.publishHandler { message ->
                    publicationCount.incrementAndGet()
                    accepted.complete(message.payload().length())
                }
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt") { socket, listener ->
                assertEquals(listOf(0x20, 0x02, 0x00, 0x00), mqttConnect(socket, listener))
                socket.sendBinary(ByteBuffer.wrap(publishPacket(32)), true).get(5, TimeUnit.SECONDS)
                assertEquals(32, accepted.get(5, TimeUnit.SECONDS))

                socket.sendBinary(ByteBuffer.wrap(publishPacket(256)), true).get(5, TimeUnit.SECONDS)
                assertEquals(1009, listener.closed.get(5, TimeUnit.SECONDS),
                    "The remote WebSocket must report an oversized frame before the fixture aborts it")
                assertEquals(1, publicationCount.get(), "The oversized frame must not reach the MQTT publication handler")
            }
        }
    }

    @Test
    fun `custom WebSocket transport reports MQTT decoder limits independently of frame limits`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val accepted = CompletableFuture<Int>()
        val rejected = CompletableFuture<Throwable>()
        val publicationCount = AtomicInteger()
        withWebSocketTransport { vertx ->
            val options = MqttServerOptions().setMaxMessageSize(128).apply { setWebSocketMaxFrameSize(1024) }
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt", options) { endpoint ->
                endpoint.exceptionHandler { rejected.complete(it) }
                endpoint.publishHandler { message ->
                    publicationCount.incrementAndGet()
                    accepted.complete(message.payload().length())
                }
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt") { socket, listener ->
                assertEquals(listOf(0x20, 0x02, 0x00, 0x00), mqttConnect(socket, listener))
                socket.sendBinary(ByteBuffer.wrap(publishPacket(32)), true).get(5, TimeUnit.SECONDS)
                assertEquals(32, accepted.get(5, TimeUnit.SECONDS))

                socket.sendBinary(ByteBuffer.wrap(publishPacket(256)), true).get(5, TimeUnit.SECONDS)
                val failure = rejected.get(5, TimeUnit.SECONDS)
                assertNoTimeoutOrCleanupFailure(failure)
                assertTrue(generateSequence(failure) { it.cause }.any { it is TooLongFrameException },
                    "The public endpoint exception handler must observe the MQTT decoder's size rejection")
                assertEquals(1, publicationCount.get(), "The oversized MQTT packet must not become a publication")
            }
        }
    }

    @Test
    fun `custom WebSocket transport closes an idle MQTT handshake and accepts a fresh CONNECT`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val connectionCount = AtomicInteger()
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt",
                MqttServerOptions().setTimeoutOnConnect(1)) { endpoint ->
                connectionCount.incrementAndGet()
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt") { _, listener ->
                val closure = runCatching { listener.closed.get(5, TimeUnit.SECONDS) }
                if (closure.isSuccess) {
                    assertTrue(closure.getOrThrow() in 1000..4999, "The peer must deliver a real WebSocket close event")
                } else {
                    val failure = requireNotNull(closure.exceptionOrNull())
                    assertNoTimeoutOrCleanupFailure(failure)
                    assertTrue(generateSequence(failure) { it.cause }.any { it is EOFException },
                        "The idle peer must close the transport rather than merely time out the client wait")
                }
                assertEquals(0, connectionCount.get(), "A WebSocket upgrade alone must not create an MQTT endpoint")
            }

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, server.actualPort(), requestTarget = "/secure-mqtt"))
            assertEquals(1, connectionCount.get(), "The listener must remain usable after the idle peer is closed")
        }
    }

    @ParameterizedTest
    @ValueSource(strings = [
        "zero-receive-maximum", "duplicate-receive-maximum", "masked-zero-receive-maximum",
        "zero-maximum-packet-size", "duplicate-maximum-packet-size"
    ])
    fun `WebSocket MQTT5 rejects invalid CONNECT maximum properties before creating an endpoint`(scenario: String) = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val connectionCount = AtomicInteger()
        val invalidProperties = when (scenario) {
            "zero-receive-maximum" -> byteArrayOf(0x21, 0, 0)
            "duplicate-receive-maximum" -> byteArrayOf(0x21, 0, 1, 0x21, 0, 1)
            "masked-zero-receive-maximum" -> byteArrayOf(0x21, 0, 0, 0x21, 0, 1)
            "zero-maximum-packet-size" -> byteArrayOf(0x27, 0, 0, 0, 0)
            "duplicate-maximum-packet-size" -> byteArrayOf(0x27, 0, 0, 1, 0, 0x27, 0, 0, 2, 0)
            else -> error("Unknown CONNECT maximum property scenario: $scenario")
        }
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt") { endpoint ->
                connectionCount.incrementAndGet()
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt",
                acknowledgementSize = 5) { socket, listener ->
                socket.sendBinary(ByteBuffer.wrap(mqtt5ConnectPacket("invalid-$scenario", invalidProperties)), true)
                    .get(5, TimeUnit.SECONDS)
                val firstEvent = runCatching {
                    CompletableFuture.anyOf(listener.acknowledgement, listener.closed).get(5, TimeUnit.SECONDS)
                }
                firstEvent.exceptionOrNull()?.let { assertNoTimeoutOrCleanupFailure(it) }
                val firstResponse = firstEvent.getOrNull()
                if (firstResponse is List<*>) {
                    assertEquals(listOf(0x20, 0x03, 0, 0x82, 0), firstResponse,
                        "An invalid CONNECT may only receive a rejection CONNACK; application callbacks=${connectionCount.get()}")
                }
                assertRemoteWebSocketClosed(listener)
                assertEquals(0, connectionCount.get(),
                    "An invalid CONNECT must be rejected before the application can accept an endpoint")
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt",
                acknowledgementSize = 5) { socket, listener ->
                val validProperties = byteArrayOf(0x21, 0, 1, 0x27, 0, 0, 1, 0)
                socket.sendBinary(ByteBuffer.wrap(mqtt5ConnectPacket("valid-after-$scenario", validProperties)), true)
                    .get(5, TimeUnit.SECONDS)
                assertEquals(listOf(0x20, 0x03, 0, 0, 0), listener.acknowledgement.get(5, TimeUnit.SECONDS),
                    "The same listener must accept a valid MQTT 5 connection after rejecting the invalid peer")
                assertEquals(1, connectionCount.get(), "Only the subsequent valid CONNECT may reach the application")
            }
        }
    }

    @Test
    fun `WebSocket MQTT5 rejects zero Topic Alias with DISCONNECT`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val publications = AtomicInteger()
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt") { endpoint ->
                endpoint.publishHandler { publications.incrementAndGet() }
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt",
                acknowledgementSize = 5) { socket, listener ->
                val connect = mqtt5ConnectPacket("zero-topic-alias-wss", byteArrayOf())
                socket.sendBinary(ByteBuffer.wrap(connect), true).get(5, TimeUnit.SECONDS)
                assertEquals(listOf(0x20, 0x03, 0, 0, 0), listener.acknowledgement.get(5, TimeUnit.SECONDS))

                val body = byteArrayOf(0, 1, 't'.code.toByte(), 0, 1, 3, 0x23, 0, 0, 'x'.code.toByte())
                val publish = byteArrayOf(0x32) + mqttVariableLength(body.size) + body
                socket.sendBinary(ByteBuffer.wrap(publish), true).get(5, TimeUnit.SECONDS)
                val disconnect = listener.followingPacket.get(5, TimeUnit.SECONDS)
                assertEquals(0xE0, disconnect.first())
                assertEquals(0x94, disconnect[2])
                assertRemoteWebSocketClosed(listener)
                assertEquals(0, publications.get())
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["duplicate-content-type", "subscription-identifier"])
    fun `WebSocket MQTT5 rejects invalid properties in a fragmented PUBLISH`(scenario: String) = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val publications = AtomicInteger()
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt") { endpoint ->
                endpoint.publishHandler { publications.incrementAndGet() }
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt",
                acknowledgementSize = 5) { socket, listener ->
                val connect = mqtt5ConnectPacket("$scenario-wss", byteArrayOf())
                socket.sendBinary(ByteBuffer.wrap(connect), true).get(5, TimeUnit.SECONDS)
                assertEquals(listOf(0x20, 0x03, 0, 0, 0), listener.acknowledgement.get(5, TimeUnit.SECONDS))

                val properties = when (scenario) {
                    "duplicate-content-type" -> byteArrayOf(0x03, 0, 1, 'a'.code.toByte(), 0x03, 0, 1, 'b'.code.toByte())
                    "subscription-identifier" -> byteArrayOf(0x0B, 0x80.toByte(), 0x01)
                    else -> error("Unknown PUBLISH property scenario: $scenario")
                }
                val publishHeader = byteArrayOf(0, 1, 't'.code.toByte(), 0, 1) +
                    mqttVariableLength(properties.size)
                val remainingLength = publishHeader.size + properties.size + 1
                val firstFragment = byteArrayOf(0x32) + mqttVariableLength(remainingLength) +
                    publishHeader + properties.copyOfRange(0, properties.lastIndex)
                val continuation = byteArrayOf(properties.last(), 'x'.code.toByte())
                socket.sendBinary(ByteBuffer.wrap(firstFragment), false).get(5, TimeUnit.SECONDS)
                socket.sendBinary(ByteBuffer.wrap(continuation), true).get(5, TimeUnit.SECONDS)

                val disconnect = listener.followingPacket.get(5, TimeUnit.SECONDS)
                assertEquals(0xE0, disconnect.first())
                assertEquals(0x82, disconnect[2])
                assertRemoteWebSocketClosed(listener)
                assertEquals(0, publications.get())
            }
        }
    }

    @Test
    fun `WebSocket MQTT5 sends a compact DISCONNECT within the peer Maximum Packet Size`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt") { endpoint ->
                endpoint.publishHandler {
                    val details = MqttProperties().apply {
                        add(MqttProperties.StringProperty(MqttProperties.REASON_STRING, "Message rate limit reached"))
                    }
                    endpoint.disconnect(MqttDisconnectReasonCode.MESSAGE_RATE_TOO_HIGH, details)
                }
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt",
                acknowledgementSize = 5) { socket, listener ->
                val connect = mqtt5ConnectPacket("short-control-wss", byteArrayOf(0x27, 0, 0, 0, 5))
                socket.sendBinary(ByteBuffer.wrap(connect), true).get(5, TimeUnit.SECONDS)
                assertEquals(listOf(0x20, 0x03, 0, 0, 0), listener.acknowledgement.get(5, TimeUnit.SECONDS))
                val publish = byteArrayOf(0x30, 5, 0, 1, 't'.code.toByte(), 0, 'x'.code.toByte())
                socket.sendBinary(ByteBuffer.wrap(publish), true).get(5, TimeUnit.SECONDS)
                assertEquals(listOf(0xE0, 0x01, 0x96), listener.followingPacket.get(5, TimeUnit.SECONDS))
                assertRemoteWebSocketClosed(listener)
            }
        }
    }

    @Test
    fun `WebSocket MQTT5 enforces the inbound packet size after a fragmented Remaining Length`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val publications = AtomicInteger()
        val maximum = 131
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt",
                MqttServerOptions().setMaxMessageSize(maximum)) { endpoint ->
                endpoint.publishHandler { message ->
                    publications.incrementAndGet()
                    endpoint.publishAcknowledge(message.messageId())
                }
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt",
                acknowledgementSize = 5) { socket, listener ->
                val connect = mqtt5ConnectPacket("packet-size-wss", byteArrayOf())
                socket.sendBinary(ByteBuffer.wrap(connect), true).get(5, TimeUnit.SECONDS)
                assertEquals(listOf(0x20, 0x03, 0, 0, 0), listener.acknowledgement.get(5, TimeUnit.SECONDS))

                val remainingLength = mqttVariableLength(maximum - 2)
                assertEquals(2, remainingLength.size)
                socket.sendBinary(ByteBuffer.wrap(byteArrayOf(0x32, remainingLength[0])), false)
                    .get(5, TimeUnit.SECONDS)
                // The oversized complete packet is already known from its header.
                socket.sendBinary(ByteBuffer.wrap(byteArrayOf(remainingLength[1])), true)
                    .get(5, TimeUnit.SECONDS)

                val disconnect = listener.followingPacket.get(5, TimeUnit.SECONDS)
                assertEquals(0xE0, disconnect.first())
                assertEquals(0x95, disconnect[2])
                assertRemoteWebSocketClosed(listener)
                assertEquals(0, publications.get())
            }
        }
    }

    @Test
    fun `WebSocket MQTT5 rejects a forbidden SUBSCRIBE property before the callback`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val subscriptions = AtomicInteger()
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt") { endpoint ->
                endpoint.subscribeHandler { subscriptions.incrementAndGet() }
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt",
                acknowledgementSize = 5) { socket, listener ->
                val connect = mqtt5ConnectPacket("subscribe-content-type-wss", byteArrayOf())
                socket.sendBinary(ByteBuffer.wrap(connect), true).get(5, TimeUnit.SECONDS)
                assertEquals(listOf(0x20, 0x03, 0, 0, 0), listener.acknowledgement.get(5, TimeUnit.SECONDS))

                val contentType = byteArrayOf(0x03, 0, 1, 'a'.code.toByte())
                val variableHeader = byteArrayOf(0, 1) + mqttVariableLength(contentType.size)
                val filter = byteArrayOf(0, 1, 't'.code.toByte(), 0)
                val remainingLength = variableHeader.size + contentType.size + filter.size
                val first = byteArrayOf(0x82.toByte()) + mqttVariableLength(remainingLength) +
                    variableHeader + contentType.copyOfRange(0, 2)
                socket.sendBinary(ByteBuffer.wrap(first), false).get(5, TimeUnit.SECONDS)
                socket.sendBinary(ByteBuffer.wrap(contentType.copyOfRange(2, contentType.size) + filter), true)
                    .get(5, TimeUnit.SECONDS)

                val disconnect = listener.followingPacket.get(5, TimeUnit.SECONDS)
                assertEquals(0xE0, disconnect.first())
                assertEquals(0x81, disconnect[2])
                assertRemoteWebSocketClosed(listener)
                assertEquals(0, subscriptions.get())
            }
        }
    }

    @Test
    fun `WebSocket MQTT5 accepts a fragmented CONNECT followed by a coalesced PING`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        val connectionCount = AtomicInteger()
        val userProperties = ByteArrayOutputStream().also { bytes ->
            DataOutputStream(bytes).use { output ->
                repeat(2) {
                    output.writeByte(0x26)
                    output.writeUTF("probe!")
                    output.writeUTF("allowed!" + "x".repeat(70))
                }
            }
        }.toByteArray()
        val connect = mqtt5ConnectPacket("fragmented-mqtt5", byteArrayOf(0x21, 0, 1) + userProperties)
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, "/secure-mqtt") { endpoint ->
                connectionCount.incrementAndGet()
                endpoint.accept(false)
            }

            withWebSocketClient(certificates, server.actualPort(), requestTarget = "/secure-mqtt",
                acknowledgementSize = 5) { socket, listener ->
                // Both lengths need two bytes; stop inside the Properties Length
                // before finishing this MQTT stream in a WebSocket continuation.
                socket.sendBinary(ByteBuffer.wrap(connect.copyOfRange(0, 14)), false).get(5, TimeUnit.SECONDS)
                socket.sendBinary(ByteBuffer.wrap(connect.copyOfRange(14, connect.size) +
                    byteArrayOf(0xC0.toByte(), 0)), true).get(5, TimeUnit.SECONDS)

                // Direct accept(false) emits an empty MQTT 5 property section.
                assertEquals(listOf(0x20, 0x03, 0, 0, 0), listener.acknowledgement.get(5, TimeUnit.SECONDS))
                assertEquals(listOf(0xD0, 0), listener.followingPacket.get(5, TimeUnit.SECONDS),
                    "The coalesced PINGREQ must survive CONNECT validation and return one complete PINGRESP")
                assertEquals(1, connectionCount.get(),
                    "Repeated User Properties and 0x21 inside their content must not reject a valid CONNECT")
            }
        }
    }

    @Test
    fun `different WebSocket ports retain their individual paths on the same Vertx`() = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withWebSocketTransport { vertx ->
            val first = listenWebSocketServer(vertx, certificates, "/alpha")
            val second = listenWebSocketServer(vertx, certificates, "/beta")
            assertTrue(first.actualPort() != second.actualPort())

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, first.actualPort(), requestTarget = "/alpha"))
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, second.actualPort(), requestTarget = "/beta"))
            assertUpgradeNotFound(runCatching {
                websocketConnect(certificates, first.actualPort(), requestTarget = "/beta")
            })
            assertUpgradeNotFound(runCatching {
                websocketConnect(certificates, second.actualPort(), requestTarget = "/alpha")
            })

            withTimeout(15_000) { first.close().coAwait() }
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, second.actualPort(), requestTarget = "/beta"))
        }
    }

    @ParameterizedTest(name = "literal raw WebSocket target {0}")
    @ValueSource(strings = ["/", "/secure-mqtt", "/mqtt/", "/a//b", "/mqtt:ws", "/m%71tt", "/%E8%AE%BE%E5%A4%87"])
    fun `configured ASCII raw WebSocket paths and queries retain their literal wire semantics`(path: String) = runBlocking<Unit> {
        val certificates = runInterruptible(Dispatchers.IO) { TlsTestCertificates(directory) }
        withWebSocketTransport { vertx ->
            val server = listenWebSocketServer(vertx, certificates, path)

            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, server.actualPort(), requestTarget = path))
            if (path == "/m%71tt") {
                assertUpgradeNotFound(runCatching {
                    websocketConnect(certificates, server.actualPort(), requestTarget = "/mqtt")
                })
            }
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00),
                websocketConnect(certificates, server.actualPort(), requestTarget = "$path?probe=raw"))
        }
    }

    private fun clientAuthentication(mode: String, trust: Path): JsonObject = JsonObject().put("clientAuth", mode)
        .put("trustStore", trust.toString()).put("trustStorePassword", TlsTestCertificates.PASSWORD)

    private fun assertCertificateWasSelected(client: TlsTestCertificates.ClientContext) {
        assertTrue(client.certificateSelections.get() > 0, "The JDK engine must select the explicit client certificate")
        assertTrue(client.certificateChainReads.get() > 0, "The JDK handshake must read the selected certificate chain")
    }

    private fun assertUpgradeNotFound(exchange: Result<*>) {
        assertTrue(exchange.isFailure, "An unmatched WebSocket path must receive HTTP 404")
        val original = requireNotNull(exchange.exceptionOrNull())
        assertNoTimeoutOrCleanupFailure(original)
        var failure = original
        while (failure is ExecutionException || failure is CompletionException) failure = requireNotNull(failure.cause)
        val rejection = assertInstanceOf(WebSocketHandshakeException::class.java, failure,
            "An unmatched path must fail the real HTTP upgrade")
        assertEquals(404, rejection.response.statusCode(), "An unmatched path must receive an exact HTTP 404")
    }

    private fun assertNoTimeoutOrCleanupFailure(failure: Throwable) {
        val causes = generateSequence(failure) { it.cause }.toList()
        assertTrue(causes.all { it.suppressed.isEmpty() },
            "An expected rejection must not hide a suppressed cleanup failure: $failure")
        assertTrue(causes.none { it is TimeoutException || it is HttpTimeoutException ||
            it is SocketTimeoutException || it is TimeoutCancellationException },
            "A timeout cannot establish an actual deployment, TLS or WebSocket rejection: $failure")
    }

    private fun assertRemoteWebSocketClosed(listener: MqttAcknowledgementListener) {
        val closure = runCatching { listener.closed.get(5, TimeUnit.SECONDS) }
        if (closure.isSuccess) {
            assertTrue(closure.getOrThrow() in 1000..4999, "The remote peer must send a real WebSocket close event")
        } else {
            val failure = requireNotNull(closure.exceptionOrNull())
            assertNoTimeoutOrCleanupFailure(failure)
            assertTrue(generateSequence(failure) { it.cause }.any {
                it is EOFException || (it is SocketException && it.message.orEmpty().contains("reset", ignoreCase = true)) ||
                    (it is IOException && it.message == "closed input")
            }, "The remote peer must end the transport before the fixture aborts the WebSocket: $failure")
        }
    }

    private fun assertRejected(exchange: Result<*>) {
        assertTrue(exchange.isFailure, "Rejected TLS clients must not receive a successful MQTT CONNACK")
        var failure = exchange.exceptionOrNull()
        while (failure is ExecutionException || failure is CompletionException) failure = failure.cause
        val root = requireNotNull(failure)
        assertNoTimeoutOrCleanupFailure(root)
        assertTrue(root is SSLException || root is IOException,
            "Rejection must be a real network failure, rather than an assertion or test-fixture error: $failure")
    }

    private suspend fun plainTcpConnect(port: Int): List<Int> = runInterruptible(Dispatchers.IO) {
        Socket().use { socket ->
            socket.soTimeout = 5_000
            socket.connect(InetSocketAddress("127.0.0.1", port), 5_000)
            socket.outputStream.write(connectPacket("plain-tcp-${UUID.randomUUID()}"))
            val input = DataInputStream(socket.inputStream)
            val acknowledgement = List(4) { input.readUnsignedByte() }
            socket.outputStream.write(byteArrayOf(0xE0.toByte(), 0))
            acknowledgement
        }
    }

    private suspend fun websocketConnect(certificates: TlsTestCertificates, port: Int,
                                         client: TlsTestCertificates.ClientContext? = null,
                                         secure: Boolean = true, protocols: List<String> = emptyList(),
                                         ciphers: List<String> = emptyList(),
                                          requestTarget: String = "/mqtt",
                                          headers: Map<String, String> = emptyMap()): List<Int> =
        withWebSocketClient(certificates, port, client, secure, protocols, ciphers, requestTarget, headers) { socket, listener ->
            val acknowledgement = mqttConnect(socket, listener)
            socket.sendBinary(ByteBuffer.wrap(byteArrayOf(0xE0.toByte(), 0)), true).get(5, TimeUnit.SECONDS)
            acknowledgement
        }

    private fun mqttConnect(socket: WebSocket, listener: MqttAcknowledgementListener): List<Int> {
        socket.sendBinary(ByteBuffer.wrap(connectPacket("wss-${UUID.randomUUID()}")), true).get(5, TimeUnit.SECONDS)
        return listener.acknowledgement.get(5, TimeUnit.SECONDS)
    }

    private suspend fun <T> withWebSocketClient(certificates: TlsTestCertificates, port: Int,
                                               client: TlsTestCertificates.ClientContext? = null,
                                               secure: Boolean = true, protocols: List<String> = emptyList(),
                                               ciphers: List<String> = emptyList(),
                                               requestTarget: String = "/mqtt",
                                               headers: Map<String, String> = emptyMap(),
                                               acknowledgementSize: Int = 4,
                                               exchange: (WebSocket, MqttAcknowledgementListener) -> T): T =
        runInterruptible(Dispatchers.IO) {
            val context = client?.context ?: certificates.trustedClientContext()
            val parameters = context.defaultSSLParameters.apply {
                endpointIdentificationAlgorithm = "HTTPS"
                if (protocols.isNotEmpty()) this.protocols = protocols.toTypedArray()
                if (ciphers.isNotEmpty()) cipherSuites = ciphers.toTypedArray()
            }
            val httpClient = HttpClient.newBuilder().sslContext(context).sslParameters(parameters)
                .connectTimeout(Duration.ofSeconds(5)).build()
            var websocket: WebSocket? = null
            var waiting: CompletableFuture<WebSocket>? = null
            val closing = AtomicBoolean()
            val ownedWebSocket = AtomicReference<WebSocket?>()
            var primaryFailure: Throwable? = null
            try {
                val listener = MqttAcknowledgementListener(acknowledgementSize)
                val scheme = if (secure) "wss" else "ws"
                val builder = httpClient.newWebSocketBuilder().subprotocols("mqtt")
                    .connectTimeout(Duration.ofSeconds(5))
                headers.forEach { (name, value) -> builder.header(name, value) }
                val handshake = builder.buildAsync(URI("$scheme://127.0.0.1:$port$requestTarget"), listener)
                handshake.whenComplete { connected, _ ->
                    if (connected != null) {
                        if (closing.get()) connected.abort() else {
                            ownedWebSocket.set(connected)
                            if (closing.get()) ownedWebSocket.getAndSet(null)?.abort()
                        }
                    }
                }
                // Cancel only our wait; the source must still deliver a late socket to its cleanup callback.
                val awaited = handshake.copy()
                waiting = awaited
                val connected = awaited.get(8, TimeUnit.SECONDS)
                websocket = connected
                assertEquals("mqtt", connected.subprotocol, "The independent client must negotiate the MQTT subprotocol")
                exchange(connected, listener)
            } catch (failure: Throwable) {
                primaryFailure = failure
                throw failure
            } finally {
                closing.set(true)
                websocket?.abort()
                ownedWebSocket.getAndSet(null)?.abort()
                waiting?.cancel(true)
                runCatching {
                    httpClient.shutdownNow()
                    check(httpClient.awaitTermination(Duration.ofSeconds(5))) { "Independent WSS client did not terminate" }
                }.onFailure { cleanup -> primaryFailure?.addSuppressed(cleanup) ?: throw cleanup }
            }
        }

    private class MqttAcknowledgementListener(private val acknowledgementSize: Int = 4) : WebSocket.Listener {
        val acknowledgement = CompletableFuture<List<Int>>()
        val followingPacket = CompletableFuture<List<Int>>()
        val closed = CompletableFuture<Int>()
        private val bytes = mutableListOf<Int>()

        override fun onOpen(webSocket: WebSocket) {
            webSocket.request(1)
        }

        override fun onBinary(webSocket: WebSocket, data: ByteBuffer, last: Boolean): CompletionStage<*> {
            while (data.hasRemaining()) bytes.add(data.get().toInt() and 0xFF)
            if (bytes.size >= acknowledgementSize) acknowledgement.complete(bytes.take(acknowledgementSize))
            if (!followingPacket.isDone) completeFollowingPacket()
            webSocket.request(1)
            return CompletableFuture.completedFuture<Void>(null)
        }

        private fun completeFollowingPacket() {
            var remaining = 0
            repeat(4) { digit ->
                val lengthIndex = acknowledgementSize + 1 + digit
                val value = bytes.getOrNull(lengthIndex) ?: return
                remaining = remaining or ((value and 0x7f) shl (digit * 7))
                if (value and 0x80 == 0) {
                    val end = lengthIndex + 1 + remaining
                    if (bytes.size >= end) followingPacket.complete(bytes.subList(acknowledgementSize, end).toList())
                    return
                }
            }
            followingPacket.completeExceptionally(IllegalStateException("Invalid MQTT Remaining Length after CONNACK"))
        }

        override fun onClose(webSocket: WebSocket, statusCode: Int, reason: String): CompletionStage<*> {
            closed.complete(statusCode)
            acknowledgement.completeExceptionally(EOFException("WebSocket closed before CONNACK: $statusCode $reason"))
            followingPacket.completeExceptionally(EOFException("WebSocket closed before the next MQTT packet: $statusCode $reason"))
            return CompletableFuture.completedFuture<Void>(null)
        }

        override fun onError(webSocket: WebSocket, error: Throwable) {
            closed.completeExceptionally(error)
            acknowledgement.completeExceptionally(error)
            followingPacket.completeExceptionally(error)
        }
    }

    private data class EndpointMetadata(val requestUri: String, val probeHeader: String?, val remoteHost: String,
                                        val remotePort: Int, val localPort: Int, val secure: Boolean,
                                        val hasSslSession: Boolean)

    private suspend fun listenWebSocketServer(vertx: Vertx, certificates: TlsTestCertificates, path: String,
                                              options: MqttServerOptions = MqttServerOptions(),
                                              endpointHandler: (MqttEndpoint) -> Unit = { it.accept(false) }): MqttServer {
        options.isUseWebSocket = true
        options.configureTls(SslConfig.fromJson(JsonObject().put("enabled", true)
            .put("keyStore", certificates.serverKeyStore.toString())
            .put("keyStorePassword", TlsTestCertificates.PASSWORD)))
        val server: MqttServer = PathAwareMqttServer(vertx, options, path)
        server.endpointHandler(endpointHandler)
        return withTimeout(15_000) { server.listen(0, "127.0.0.1").coAwait() }
    }

    private suspend fun withWebSocketTransport(test: suspend (Vertx) -> Unit) {
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(2))
        var primaryFailure: Throwable? = null
        try {
            test(vertx)
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                runCatching { withTimeout(20_000) { vertx.close().coAwait() } }
                    .onFailure { cleanup -> primaryFailure?.addSuppressed(cleanup) ?: throw cleanup }
            }
        }
    }

    private suspend fun withBroker(certificates: TlsTestCertificates, sslOverrides: JsonObject = JsonObject(),
                                   startSession: Boolean = true,
                                   websocketPath: String? = null,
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
            val started = runInterruptible(Dispatchers.IO) {
                Ignition.start(nodeConfig(work)).also { ignite = it }
            }
            val storage = runInterruptible(Dispatchers.IO) {
                IgniteStorageManager(started, CacheConfigurations.fromJson(JsonObject()))
            }
            val tcpPort = freePort()
            val websocketPort = freePort()
            val configuration = JsonObject().put("mqtt", JsonObject()
                .put("allowAnonymous", true).put("checkAuthorization", false)
                .put("connectionTimeout", 10_000)
                .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", tcpPort))
                .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", websocketPort)
                    .put("ssl", JsonObject().put("enabled", true)
                        .put("keyStore", certificates.serverKeyStore.toString())
                        .put("keyStorePassword", TlsTestCertificates.PASSWORD).mergeIn(sslOverrides))))
                .put("api", JsonObject().put("port", 0).put("jwt", JsonObject().put("secret", "tls-main-test-secret")))
            websocketPath?.let { configuration.getJsonObject("mqtt").getJsonObject("websocket").put("path", it) }
            val config = TaiyiConfig.fromJson(configuration)
            val manager = ClientManager(config.mqtt)
            Application.config = config
            Application.storageManager = storage
            Application.clientManager = manager
            Application.subTreeManager = SubscriptionTreeManager(storage)
            Application.handlerRegistry = HandlerRegistry()
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.nodeId = "mqtt-websocket-tls-test"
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
        igniteInstanceName = "mqtt-websocket-tls-${UUID.randomUUID()}"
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

    private fun mqtt5ConnectPacket(clientId: String, properties: ByteArray): ByteArray {
        val id = clientId.toByteArray(Charsets.UTF_8)
        val variableHeader = byteArrayOf(0, 4, 'M'.code.toByte(), 'Q'.code.toByte(), 'T'.code.toByte(),
            'T'.code.toByte(), 5, 2, 0, 60) + mqttVariableLength(properties.size) + properties
        val payload = byteArrayOf((id.size ushr 8).toByte(), id.size.toByte()) + id
        return byteArrayOf(0x10) + mqttVariableLength(variableHeader.size + payload.size) + variableHeader + payload
    }

    private fun mqttVariableLength(value: Int): ByteArray {
        val encoded = mutableListOf<Byte>()
        var remaining = value
        do {
            val digit = remaining % 128
            remaining /= 128
            encoded.add((digit or (if (remaining > 0) 0x80 else 0)).toByte())
        } while (remaining > 0)
        return encoded.toByteArray()
    }

    private fun publishPacket(payloadSize: Int): ByteArray {
        val body = byteArrayOf(0, 1, 't'.code.toByte()) + ByteArray(payloadSize) { 'x'.code.toByte() }
        val remainingLength = mutableListOf<Byte>()
        var remaining = body.size
        do {
            val digit = remaining % 128
            remaining /= 128
            remainingLength.add((digit or (if (remaining > 0) 0x80 else 0)).toByte())
        } while (remaining > 0)
        return byteArrayOf(0x30) + remainingLength.toByteArray() + body
    }

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }
}
