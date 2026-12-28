package com.wind.taiyi.e2e.deployment

import com.wind.taiyi.support.TlsTestCertificates
import io.vertx.config.ConfigRetriever
import io.vertx.config.ConfigRetrieverOptions
import io.vertx.config.ConfigStoreOptions
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import java.io.DataInputStream
import java.io.EOFException
import java.net.ConnectException
import java.net.InetSocketAddress
import java.net.NoRouteToHostException
import java.net.Socket
import java.net.SocketException
import java.net.SocketTimeoutException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.net.http.WebSocket
import java.net.http.WebSocketHandshakeException
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.CompletionStage
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import javax.net.ssl.SSLException
import javax.net.ssl.SSLSocket

@Tag("e2e")
class DockerDeploymentE2eTest {
    private val repository = Path.of("").toAbsolutePath().normalize()
    private val runId = UUID.randomUUID().toString()
    private val image = "taiyi-deployment-test:$runId"
    private val network = "taiyi-deployment-$runId"
    private val container = "taiyi-deployment-node-$runId"
    private val hashContainer = "taiyi-deployment-hash-$runId"
    private val artifacts = repository.resolve(".scratch/deployment-03i").resolve(runId)
    private var commandNumber = 0

    // This single-node tracer proves image assembly, not the separate three-member Kubernetes exit.
    @Test
    fun `new image runs projected production TLS configuration with private probes and handles TERM`() {
        runProjectedProductionTlsDeployment(requireClientIdentity = false)
    }

    @Test
    fun `new image requires API client identity while private probes remain available and handles TERM`() {
        runProjectedProductionTlsDeployment(requireClientIdentity = true)
    }

    @Test
    fun `new image honors a configured custom WebSocket path with real production MQTT authentication`() {
        runProjectedProductionTlsDeployment(requireClientIdentity = false, webSocketPath = "/secure-mqtt")
    }

    private fun runProjectedProductionTlsDeployment(requireClientIdentity: Boolean, webSocketPath: String? = null) {
        Files.createDirectories(artifacts)
        val privateDirectory = Files.createTempDirectory(artifacts, "private-")
        var imageAttempted = false
        var hashAttempted = false
        var networkAttempted = false
        var containerAttempted = false
        var primaryFailure: Throwable? = null
        try {
            docker("engine", listOf("info", "--format", "{{.ServerVersion}}"))
            val jars = Files.list(repository.resolve("build/libs")).use { paths ->
                paths.filter { it.fileName.toString().endsWith("-all.jar") }.toList()
            }
            assertEquals(1, jars.size, "Build exactly one current shadowJar before running this deployment test")
            val sourceHash = sha256(jars.single())
            Files.writeString(artifacts.resolve("source-jar-sha256.txt"), sourceHash)

            imageAttempted = true
            docker("image-build", listOf("build", "--progress=plain", "--tag", image,
                "--file", "Dockerfile", "."), timeoutSeconds = 300)
            val inspection = JsonArray(docker("image-inspect", listOf("image", "inspect", image)).output)
                .getJsonObject(0)
            val healthcheck = inspection.getJsonObject("Config").getJsonObject("Healthcheck")
            assertNotNull(healthcheck, "The newly built image must declare its executable readiness HEALTHCHECK")
            val healthCommand = requireNotNull(healthcheck).getJsonArray("Test")
            assertTrue(healthCommand != null && !healthCommand.isEmpty && healthCommand.getString(0) != "NONE",
                "The newly built image must enable an executable readiness HEALTHCHECK")

            hashAttempted = true
            val imageHash = docker("image-jar-sha256", listOf("run", "--rm", "--name", hashContainer,
                "--entrypoint", "sha256sum", image, "/app/app.jar")).output.trim().substringBefore(' ')
            assertEquals(sourceHash, imageHash.lowercase(), "The new image must contain the current source build artifact")

            val configuration = Files.createDirectory(privateDirectory.resolve("config"))
            projectRepositoryConfigMap(configuration)
            if (webSocketPath != null) {
                val projected = configuration.resolve("mqtt.yaml")
                val source = Files.readString(projected)
                val defaultPath = "path: \"/mqtt\""
                assertEquals(1, Regex(Regex.escape(defaultPath)).findAll(source).count(),
                    "The custom-path tracer must replace exactly the declared WebSocket path")
                Files.writeString(projected, source.replace(defaultPath, "path: \"$webSocketPath\""))
            }
            if (requireClientIdentity) {
                for ((name, listenerCount) in listOf("api.yaml" to 1, "mqtt.yaml" to 2)) {
                    val projected = configuration.resolve(name)
                    val source = Files.readString(projected)
                    val originalClientAuth = "clientAuth: \"NONE\""
                    assertEquals(listenerCount, Regex(Regex.escape(originalClientAuth)).findAll(source).count(),
                        "The mTLS tracer must replace exactly the expected listener settings in $name")
                    Files.writeString(projected, source.replace(originalClientAuth, "clientAuth: \"REQUIRED\""))
                }
            }
            val certificateDirectory = Files.createDirectory(privateDirectory.resolve("certificates"))
            val certificates = TlsTestCertificates(certificateDirectory)
            Files.copy(certificates.serverStoreAs("PKCS12"), certificateDirectory.resolve("broker.p12"))
            Files.copy(certificates.clientAuthenticationTrustStore(), certificateDirectory.resolve("truststore.p12"))
            val environment = privateDirectory.resolve("secrets.env")
            Files.writeString(environment, listOf(
                "NODE_ID=$container",
                "CLUSTER_HOST=$container",
                "IGNITE_LOCAL_HOST=$container",
                "JWT_SECRET=deployment-jwt-$runId-unique-production-test-secret",
                "KEYSTORE_PASSWORD=${TlsTestCertificates.PASSWORD}",
                "TRUSTSTORE_PASSWORD=${TlsTestCertificates.PASSWORD}",
                "JAVA_TOOL_OPTIONS=-Dconfig.dir=/app/config"
            ).joinToString("\n", postfix = "\n"))

            networkAttempted = true
            docker("network-create", listOf("network", "create", network))
            containerAttempted = true
            docker("container-create", listOf("create", "--name", container, "--hostname", container,
                "--network", network, "--network-alias", "taiyi-cluster-service.taiyi-mqtt.svc.cluster.local",
                "--publish", "127.0.0.1::8080", "--publish", "127.0.0.1::1883", "--publish", "127.0.0.1::8883",
                "--mount", "type=bind,source=$configuration,target=/app/config,readonly",
                "--mount", "type=bind,source=$certificateDirectory,target=/app/certs,readonly",
                "--env-file", environment.toString(), image))
            docker("container-start", listOf("start", container))
            val ports = JsonObject(docker("published-ports", listOf("inspect", "--format",
                "{{json .NetworkSettings.Ports}}", container)).output)
            assertTrue(ports.getValue("8082/tcp") == null, "The loopback-only health listener must not be published")
            val apiBinding = ports.getJsonArray("8080/tcp").getJsonObject(0)
            assertEquals("127.0.0.1", apiBinding.getString("HostIp"))
            val apiPort = apiBinding.getString("HostPort").toInt()
            val tcpBinding = ports.getJsonArray("1883/tcp").getJsonObject(0)
            val wssBinding = ports.getJsonArray("8883/tcp").getJsonObject(0)
            assertEquals("127.0.0.1", tcpBinding.getString("HostIp"))
            assertEquals("127.0.0.1", wssBinding.getString("HostIp"))

            awaitHealthy()
            assertNotEquals("0", docker("runtime-user", listOf("exec", container, "id", "-u")).output.trim(),
                "The broker must run without root privileges while reading the mounted certificate Secret")
            val executableHealthCommand = when (requireNotNull(healthCommand).getString(0)) {
                "CMD" -> healthCommand.list.map { it.toString() }.drop(1)
                "CMD-SHELL" -> listOf("sh", "-c", healthCommand.getString(1))
                else -> error("The image must use a Docker CMD or CMD-SHELL healthcheck")
            }
            docker("declared-healthcheck", listOf("exec", container) + executableHealthCommand)
            for (path in listOf("/health", "/ready")) {
                val body = docker("probe-${path.drop(1)}", listOf("exec", container, "curl", "--fail",
                    "--silent", "--show-error", "--connect-timeout", "2", "--max-time", "5",
                    "http://127.0.0.1:8082$path")).output
                assertEquals("UP", JsonObject(body).getString("status"), "The real $path probe must report UP")
            }
            var unresponsiveProbe: CommandResult? = null
            var probeFailure: Throwable? = null
            try {
                // Stop only the JVM: Docker exec remains available to run the image's declared probe.
                docker("stop-jvm", listOf("kill", "--signal", "STOP", container))
                unresponsiveProbe = docker("unresponsive-declared-healthcheck",
                    listOf("exec", container) + executableHealthCommand, timeoutSeconds = 10, expectedExitCode = 28)
            } catch (failure: Throwable) {
                probeFailure = failure
                throw failure
            } finally {
                // The signal may have arrived even if its CLI failed; always attempt exact-owner recovery.
                val interrupted = Thread.interrupted()
                try {
                    runCatching { docker("continue-jvm", listOf("kill", "--signal", "CONT", container)) }
                        .onFailure { probeFailure?.addSuppressed(it) ?: throw it }
                } finally {
                    if (interrupted) Thread.currentThread().interrupt()
                }
            }
            val recoveredProbe = docker("recovered-declared-healthcheck", listOf("exec", container) + executableHealthCommand)
            Files.writeString(artifacts.resolve("probe-negative-control.json"), JsonObject()
                .put("intervention", "SIGSTOP").put("unresponsiveExitCode", requireNotNull(unresponsiveProbe).exitCode)
                .put("recoveredExitCode", recoveredProbe.exitCode).put("readiness503Observed", false).encodePrettily())
            val credentials = JsonObject().put("username", "deployment-admin").put("password", "Deployment-admin-42!")
            val tcpPort = tcpBinding.getString("HostPort").toInt()
            val wssPort = wssBinding.getString("HostPort").toInt()
            if (requireClientIdentity) {
                verifyRequiredClientIdentityMatrix(certificates, apiPort, tcpPort, wssPort, credentials)
            } else if (webSocketPath != null) {
                verifySecureMqttDelivery(certificates, apiPort, tcpPort, wssPort, credentials, webSocketPath)
                verifyCustomWebSocketPath(certificates, wssPort, credentials, webSocketPath)
            } else {
                verifyHttpsAuthentication(certificates, apiPort, credentials)
            }
            val pidOneCommand = docker("pid-one", listOf("exec", container, "sh", "-c",
                "tr '\\000' ' ' < /proc/1/cmdline")).output.trim()
            assertEquals("java", pidOneCommand.substringBefore(' ').substringAfterLast('/'),
                "The JVM must own PID 1 so Docker delivers TERM directly to the broker")

            docker("send-term", listOf("kill", "--signal", "TERM", container))
            val waitedExit = docker("term-wait", listOf("wait", container), timeoutSeconds = 45).output.trim().toInt()
            val state = containerState("term-state")
            assertFalse(state.getBoolean("Running"), "TERM must finish within the configured observation deadline")
            assertFalse(state.getBoolean("OOMKilled"), "TERM must not complete by an out-of-memory kill")
            assertNotEquals(137, state.getInteger("ExitCode"), "TERM must not require SIGKILL")
            assertEquals(waitedExit, state.getInteger("ExitCode"))
            assertTrue(waitedExit in setOf(0, 143), "TERM must exit normally or with the JVM's SIGTERM status")
            val logs = docker("term-logs", listOf("logs", container)).output
            assertTrue(logs.contains("Shutting down Taiyi MQTT Broker..."), "TERM must enter the broker shutdown hook")
            for (failure in listOf("Broker shutdown failed", "Failed to drain broker deployments",
                "Failed to stop Main lifecycle owner")) {
                assertFalse(logs.contains(failure), "TERM must complete without a reported broker shutdown failure")
            }
            Files.writeString(artifacts.resolve("term-observation.json"), JsonObject()
                .put("exitCode", waitedExit).put("oomKilled", state.getBoolean("OOMKilled"))
                .put("readiness503Observed", false).encodePrettily())
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            // Keep all process logs and safe inspect output, but remove only this run's owned resources/material.
            val interrupted = Thread.interrupted()
            val failures = mutableListOf<Throwable>()
            fun cleanup(action: () -> Unit) {
                runCatching(action).onFailure { failures.add(it) }
            }
            if (containerAttempted) {
                cleanup { docker("final-state", listOf("inspect", "--format", "{{json .State}}", container),
                    allowMissing = "No such") }
                cleanup { docker("final-logs", listOf("logs", container), allowMissing = "No such") }
                cleanup { docker("container-remove", listOf("rm", "--force", container), allowMissing = "No such") }
            }
            if (hashAttempted) cleanup {
                docker("hash-container-remove", listOf("rm", "--force", hashContainer), allowMissing = "No such")
            }
            if (networkAttempted) cleanup {
                docker("network-remove", listOf("network", "rm", network), allowMissing = "not found")
            }
            if (imageAttempted) cleanup {
                docker("image-remove", listOf("image", "rm", image), allowMissing = "No such image")
            }
            cleanup {
                check(privateDirectory.normalize().parent == artifacts) { "Private test material must stay inside its owned run" }
                Files.walk(privateDirectory).use { paths ->
                    paths.sorted(Comparator.reverseOrder()).forEach { Files.delete(it) }
                }
            }
            if (interrupted) Thread.currentThread().interrupt()
            if (failures.isNotEmpty()) {
                val cleanupFailure = failures.first().apply { failures.drop(1).forEach { addSuppressed(it) } }
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    private fun awaitHealthy() {
        val deadline = System.nanoTime() + Duration.ofMinutes(3).toNanos()
        while (System.nanoTime() < deadline) {
            val state = containerState("startup-state")
            assertTrue(state.getBoolean("Running"), "The newly built broker exited before readiness; inspect the retained run logs")
            if (state.getJsonObject("Health")?.getString("Status") == "healthy") return
            Thread.sleep(1_000)
        }
        error("The newly built broker did not become healthy within three minutes; inspect the retained run logs")
    }

    private fun containerState(label: String): JsonObject = JsonObject(docker(label,
        listOf("inspect", "--format", "{{json .State}}", container)).output)

    private fun verifyHttpsAuthentication(certificates: TlsTestCertificates, apiPort: Int, credentials: JsonObject,
                                          identity: TlsTestCertificates.ClientContext? = null,
                                          bootstrapAdmin: Boolean = true,
                                          aclRules: Map<String, JsonObject> = emptyMap()): JsonObject {
        val context = identity?.context ?: certificates.trustedClientContext()
        val builder = HttpClient.newBuilder().sslContext(context)
        if (identity != null) builder.sslParameters(context.defaultSSLParameters.apply {
            endpointIdentificationAlgorithm = "HTTPS"
            protocols = arrayOf("TLSv1.2")
        })
        val client = builder
            .version(HttpClient.Version.HTTP_1_1).connectTimeout(Duration.ofSeconds(5)).build()
        var primaryFailure: Throwable? = null
        try {
            fun request(path: String): HttpResponse<String> = client.send(HttpRequest.newBuilder(
                URI("https://127.0.0.1:$apiPort$path")).timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(credentials.encode())).build(), HttpResponse.BodyHandlers.ofString())
            if (bootstrapAdmin) {
                val bootstrap = request("/api/bootstrap/admin")
                assertEquals(200, bootstrap.statusCode())
                assertEquals(true, JsonObject(bootstrap.body()).getBoolean("success"))
                assertTrue(bootstrap.sslSession().isPresent, "The real management API must negotiate trusted HTTPS")
            }
            val login = request("/api/auth")
            assertEquals(200, login.statusCode())
            val token = JsonObject(login.body()).getString("token")
            assertTrue(token.isNotBlank(), "The mounted production configuration must support real authentication")
            for ((operation, rule) in aclRules) {
                val request = HttpRequest.newBuilder(URI("https://127.0.0.1:$apiPort/api/acl/$operation"))
                    .timeout(Duration.ofSeconds(10))
                    .header("Authorization", "Bearer $token")
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(rule.encode())).build()
                val created = client.send(request, HttpResponse.BodyHandlers.discarding())
                assertEquals(201, created.statusCode(), "The broker must store the $operation ACL fixture")
            }
            identity?.let {
                assertTrue(it.certificateSelections.get() > 0, "The image HTTPS request must select the trusted client identity")
                assertTrue(it.certificateChainReads.get() > 0, "The image HTTPS handshake must read the selected client certificate chain")
            }
            val session = login.sslSession().orElseThrow()
            if (identity != null) assertEquals("TLSv1.2", session.protocol)
            return JsonObject().put("protocol", session.protocol).put("cipherSuite", session.cipherSuite)
                .put("loginHttpStatus", login.statusCode()).put("bootstrapAdmin", bootstrapAdmin)
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            runCatching {
                client.shutdownNow()
                check(client.awaitTermination(Duration.ofSeconds(5))) { "Deployment HTTPS client did not terminate" }
            }.onFailure { primaryFailure?.addSuppressed(it) ?: throw it }
        }
    }

    private fun verifyRequiredClientIdentityMatrix(certificates: TlsTestCertificates, apiPort: Int, tcpPort: Int,
                                                   wssPort: Int, credentials: JsonObject) {
        val observations = JsonArray()
        fun save() {
            Files.writeString(artifacts.resolve("mtls-client-identity-matrix.json"), JsonObject()
                .put("clientAuth", "REQUIRED").put("expectedCases", 12).put("observations", observations).encodePrettily())
        }
        for ((entrypoint, port) in listOf("api" to apiPort, "tcp" to tcpPort, "wss" to wssPort)) {
            for (identity in listOf(TlsTestCertificates.ClientIdentity.TRUSTED, TlsTestCertificates.ClientIdentity.NONE,
                TlsTestCertificates.ClientIdentity.FOREIGN, TlsTestCertificates.ClientIdentity.WRONG_KEY)) {
                val client = certificates.clientContext(identity)
                val exchange = runCatching {
                    identityExchange(certificates, entrypoint, port, credentials, client,
                        bootstrapAdmin = entrypoint == "api" && identity == TlsTestCertificates.ClientIdentity.TRUSTED,
                        expectTlsRejection = identity != TlsTestCertificates.ClientIdentity.TRUSTED)
                }
                val causes = generateSequence(exchange.exceptionOrNull()) { it.cause }.toList()
                val observation = JsonObject().put("entrypoint", entrypoint).put("identity", identity.name)
                    .put("connectHost", "127.0.0.1").put("port", port)
                    .put("enabledTlsProtocols", JsonArray(listOf("TLSv1.2")))
                    .put("serverTrustVerificationEnabled", true).put("hostnameVerificationEnabled", true)
                    .put("certificateSelections", client.certificateSelections.get())
                    .put("certificateChainReads", client.certificateChainReads.get())
                    .put("outcome", if (exchange.isSuccess) "accepted" else "exchange_failed")
                    .put("transport", exchange.getOrNull())
                    .put("failureTypes", JsonArray(causes.map { it.javaClass.simpleName }.distinct()))
                    .put("verified", false)
                observations.add(observation)
                save()
                if (identity == TlsTestCertificates.ClientIdentity.TRUSTED) {
                    exchange.getOrThrow()
                } else {
                    assertIdentityRejected(exchange, entrypoint)
                    observation.put("outcome", "tls_rejected")
                }
                if (identity != TlsTestCertificates.ClientIdentity.NONE) assertCertificateWasSelected(client)
                if (identity != TlsTestCertificates.ClientIdentity.TRUSTED) {
                    val recoveryClient = certificates.clientContext(TlsTestCertificates.ClientIdentity.TRUSTED)
                    val recovery = identityExchange(certificates, entrypoint, port, credentials, recoveryClient)
                    assertCertificateWasSelected(recoveryClient)
                    observation.put("trustedRecovery", recovery
                        .put("certificateSelections", recoveryClient.certificateSelections.get())
                        .put("certificateChainReads", recoveryClient.certificateChainReads.get()))
                    observation.put("privateProbeRecovery", verifyPrivateProbes("$entrypoint-${identity.name.lowercase()}"))
                }
                observation.put("verified", true)
                save()
            }
        }
        assertEquals(12, observations.size(), "All three production TLS entrypoints must verify all four client identities")
    }

    private fun identityExchange(certificates: TlsTestCertificates, entrypoint: String, port: Int,
                                 credentials: JsonObject, client: TlsTestCertificates.ClientContext,
                                 bootstrapAdmin: Boolean = false, expectTlsRejection: Boolean = false): JsonObject = when (entrypoint) {
        "api" -> verifyHttpsAuthentication(certificates, port, credentials, client, bootstrapAdmin)
        "tcp" -> mqttTcpConnect(port, credentials, client, expectTlsRejection)
        "wss" -> mqttWebSocketConnect(port, credentials, client, expectTlsRejection)
        else -> error("Unknown deployment TLS entrypoint")
    }

    private fun assertCertificateWasSelected(client: TlsTestCertificates.ClientContext) {
        assertTrue(client.certificateSelections.get() > 0, "The JDK handshake must actually select the explicit client identity")
        assertTrue(client.certificateChainReads.get() > 0, "The JDK handshake must read that identity's certificate chain")
    }

    private fun assertIdentityRejected(exchange: Result<*>, entrypoint: String) {
        assertTrue(exchange.isFailure, "A rejected identity must not receive an HTTP or successful MQTT response")
        val failure = exchange.exceptionOrNull()
        val causes = generateSequence(failure) { it.cause }.toList()
        assertTrue(causes.all { it.suppressed.isEmpty() }, "Expected identity rejection must not hide cleanup failures: $failure")
        assertTrue(causes.none { it is TimeoutException || it is HttpTimeoutException ||
            it is SocketTimeoutException || it is CancellationException },
            "A timeout or cancellation cannot prove client certificate rejection: $failure")
        assertTrue(causes.none { it is WebSocketHandshakeException },
            "An HTTP upgrade rejection cannot prove TLS client certificate rejection: $failure")
        assertTrue(causes.none { it is ConnectException || it is NoRouteToHostException },
            "A failure to connect before TLS cannot prove client certificate rejection: $failure")
        assertTrue(causes.any { it is SSLException || (entrypoint != "api" && (it is EOFException || it is SocketException)) },
            "The client identity must be rejected at the real TLS or connection boundary: $failure")
    }

    private fun verifyPrivateProbes(label: String): JsonObject {
        val observation = JsonObject()
        for (path in listOf("/health", "/ready")) {
            val body = docker("$label-${path.drop(1)}", listOf("exec", container, "curl", "--fail",
                "--silent", "--show-error", "--connect-timeout", "2", "--max-time", "5",
                "http://127.0.0.1:8082$path")).output
            assertEquals("UP", JsonObject(body).getString("status"), "The certificate-free $path probe must survive $label rejection")
            observation.put(path.drop(1), "UP")
        }
        return observation
    }

    private fun mqttTcpConnect(port: Int, credentials: JsonObject, client: TlsTestCertificates.ClientContext,
                               expectTlsRejection: Boolean): JsonObject {
        Socket().use { transport ->
            transport.connect(InetSocketAddress("127.0.0.1", port), 5_000)
            (client.context.socketFactory.createSocket(transport, "localhost", port, true) as SSLSocket).use { socket ->
                socket.soTimeout = 5_000
                socket.sslParameters = socket.sslParameters.apply { endpointIdentificationAlgorithm = "HTTPS" }
                socket.enabledProtocols = arrayOf("TLSv1.2")
                socket.startHandshake()
                check(!expectTlsRejection) { "A rejected TCP identity unexpectedly completed the TLS handshake" }
                socket.outputStream.write(mqttConnectPacket("docker-tcp-${UUID.randomUUID()}", credentials))
                val input = DataInputStream(socket.inputStream)
                val acknowledgement = List(4) { input.readUnsignedByte() }
                assertEquals(listOf(0x20, 0x02, 0x00, 0x00), acknowledgement,
                    "The production TCP listener must authenticate the account and return successful MQTT 3.1.1 CONNACK")
                socket.outputStream.write(byteArrayOf(0xE0.toByte(), 0))
                assertEquals("TLSv1.2", socket.session.protocol)
                return JsonObject().put("protocol", socket.session.protocol).put("cipherSuite", socket.session.cipherSuite)
                    .put("connack", "20020000")
            }
        }
    }

    private fun verifySecureMqttDelivery(certificates: TlsTestCertificates, apiPort: Int, tcpPort: Int,
                                         wssPort: Int, credentials: JsonObject, path: String) {
        val topic = "deployment/tls-wss/$runId"
        val subscriberId = "docker-tls-sub-$runId"
        val publisherId = "docker-wss-pub-$runId"
        fun allow(clientId: String) = JsonObject().put("clientId", clientId).put("topicPattern", topic).put("allowed", true)
        verifyHttpsAuthentication(certificates, apiPort, credentials,
            aclRules = mapOf("subscribe" to allow(subscriberId), "publish" to allow(publisherId)))

        val socketFactory = certificates.trustedClientContext().socketFactory
        fun withClient(uri: String, clientId: String, exchange: (MqttClient) -> Unit) {
            MqttClient(uri, clientId, MemoryPersistence()).use { client ->
                client.setTimeToWait(10_000)
                client.connect(MqttConnectOptions().apply {
                    setMqttVersion(MqttConnectOptions.MQTT_VERSION_3_1_1)
                    setUserName(credentials.getString("username"))
                    setPassword(credentials.getString("password").toCharArray())
                    setSocketFactory(socketFactory)
                    setHttpsHostnameVerificationEnabled(true)
                    setConnectionTimeout(5)
                    setCleanSession(true)
                })
                try {
                    exchange(client)
                } finally {
                    if (client.isConnected) client.disconnect(1_000)
                }
            }
        }

        val payload = "secure-delivery-$runId".toByteArray(Charsets.UTF_8)
        val delivery = CompletableFuture<Pair<String, MqttMessage>>()
        withClient("ssl://127.0.0.1:$tcpPort", subscriberId) { subscriber ->
            val subscription = subscriber.subscribeWithResponse(topic, 1) { receivedTopic, message ->
                delivery.complete(receivedTopic to message)
            }
            assertEquals(listOf(1), subscription.grantedQos.toList(), "The TLS subscriber must receive QoS 1 SUBACK")
            withClient("wss://127.0.0.1:$wssPort$path", publisherId) { publisher ->
                publisher.publish(topic, payload, 1, false)
                val (receivedTopic, message) = delivery.get(5, TimeUnit.SECONDS)
                assertEquals(topic, receivedTopic)
                assertEquals(1, message.qos)
                assertArrayEquals(payload, message.payload)
            }
        }
        Files.writeString(artifacts.resolve("secure-mqtt-delivery.json"), JsonObject()
            .put("publisherTransport", "wss").put("subscriberTransport", "tls")
            .put("webSocketPath", path).put("topic", topic).put("qos", 1).put("delivered", true).encodePrettily())
    }

    private fun verifyCustomWebSocketPath(certificates: TlsTestCertificates, port: Int,
                                         credentials: JsonObject, path: String) {
        val client = certificates.clientContext(TlsTestCertificates.ClientIdentity.NONE)
        val accepted = mqttWebSocketConnect(port, credentials, client, false, requestTarget = path)
        val query = mqttWebSocketConnect(port, credentials, client, false, requestTarget = "$path?probe=1")
        val rejected = runCatching { mqttWebSocketConnect(port, credentials, client, false, requestTarget = "/mqtt") }
        assertTrue(rejected.isFailure, "The former default path must be rejected by the real image")
        var failure = requireNotNull(rejected.exceptionOrNull())
        val causes = generateSequence(failure) { it.cause }.toList()
        assertTrue(causes.all { it.suppressed.isEmpty() }, "Path rejection must not hide a cleanup failure")
        assertTrue(causes.none { it is TimeoutException || it is HttpTimeoutException ||
            it is SocketTimeoutException || it is CancellationException }, "Path rejection must not be a timeout or cancellation")
        while (failure is ExecutionException || failure is CompletionException) failure = requireNotNull(failure.cause)
        assertTrue(failure is WebSocketHandshakeException, "The image must return an actual HTTP upgrade rejection: $failure")
        val status = (failure as WebSocketHandshakeException).response.statusCode()
        assertEquals(404, status, "Only the configured WebSocket path may be accepted")
        val recovered = mqttWebSocketConnect(port, credentials, client, false, requestTarget = path)
        Files.writeString(artifacts.resolve("custom-websocket-path.json"), JsonObject().put("configuredPath", path)
            .put("accepted", accepted).put("query", query).put("oldPathStatus", status).put("recovered", recovered)
            .encodePrettily())
    }

    private fun mqttWebSocketConnect(port: Int, credentials: JsonObject,
                                     client: TlsTestCertificates.ClientContext, expectTlsRejection: Boolean,
                                     requestTarget: String = "/mqtt"): JsonObject {
        val context = client.context
        val httpClient = HttpClient.newBuilder().sslContext(context).sslParameters(context.defaultSSLParameters.apply {
            endpointIdentificationAlgorithm = "HTTPS"
            protocols = arrayOf("TLSv1.2")
        }).connectTimeout(Duration.ofSeconds(5)).build()
        var websocket: WebSocket? = null
        var waiting: CompletableFuture<WebSocket>? = null
        val closing = AtomicBoolean()
        val ownedWebSocket = AtomicReference<WebSocket?>()
        var primaryFailure: Throwable? = null
        try {
            val listener = MqttAcknowledgementListener()
            val handshake = httpClient.newWebSocketBuilder().subprotocols("mqtt").connectTimeout(Duration.ofSeconds(5))
                .buildAsync(URI("wss://127.0.0.1:$port$requestTarget"), listener)
            handshake.whenComplete { connected, _ ->
                if (connected != null) {
                    if (closing.get()) connected.abort() else {
                        ownedWebSocket.set(connected)
                        if (closing.get()) ownedWebSocket.getAndSet(null)?.abort()
                    }
                }
            }
            // A late successful source handshake still reaches the exact-owner cleanup callback.
            val awaited = handshake.copy()
            waiting = awaited
            val connected = awaited.get(8, TimeUnit.SECONDS)
            websocket = connected
            check(!expectTlsRejection) { "A rejected WSS identity unexpectedly completed the TLS and HTTP upgrade handshake" }
            assertEquals("mqtt", connected.subprotocol, "The production WSS upgrade must negotiate the MQTT subprotocol")
            connected.sendBinary(ByteBuffer.wrap(mqttConnectPacket("docker-wss-${UUID.randomUUID()}", credentials)), true)
                .get(5, TimeUnit.SECONDS)
            assertEquals(listOf(0x20, 0x02, 0x00, 0x00), listener.acknowledgement.get(5, TimeUnit.SECONDS),
                "The production WSS listener must authenticate the account and return successful MQTT 3.1.1 CONNACK")
            connected.sendBinary(ByteBuffer.wrap(byteArrayOf(0xE0.toByte(), 0)), true).get(5, TimeUnit.SECONDS)
            return JsonObject().put("httpUpgradeStatus", 101).put("connack", "20020000")
                .put("protocolEvidence", "JDK WSS handshake succeeded with only TLSv1.2 enabled")
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            closing.set(true)
            val failures = mutableListOf<Throwable>()
            fun cleanup(action: () -> Unit) { runCatching(action).onFailure { failures.add(it) } }
            cleanup { websocket?.abort() }
            cleanup { ownedWebSocket.getAndSet(null)?.abort() }
            cleanup { waiting?.cancel(true) }
            cleanup {
                httpClient.shutdownNow()
                check(httpClient.awaitTermination(Duration.ofSeconds(5))) { "Deployment WSS client did not terminate" }
            }
            if (failures.isNotEmpty()) {
                val cleanupFailure = failures.first().apply { failures.drop(1).forEach { addSuppressed(it) } }
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    private class MqttAcknowledgementListener : WebSocket.Listener {
        val acknowledgement = CompletableFuture<List<Int>>()
        private val bytes = mutableListOf<Int>()

        override fun onOpen(webSocket: WebSocket) { webSocket.request(1) }

        override fun onBinary(webSocket: WebSocket, data: ByteBuffer, last: Boolean): CompletionStage<*> {
            if (bytes.size + data.remaining() > 4) {
                acknowledgement.completeExceptionally(IllegalStateException("WSS CONNACK exceeded its four-byte protocol budget"))
            } else {
                while (data.hasRemaining()) bytes.add(data.get().toInt() and 0xFF)
                if (bytes.size == 4) acknowledgement.complete(bytes.toList())
            }
            webSocket.request(1)
            return CompletableFuture.completedFuture<Void>(null)
        }

        override fun onClose(webSocket: WebSocket, statusCode: Int, reason: String): CompletionStage<*> {
            acknowledgement.completeExceptionally(EOFException("WSS closed before MQTT CONNACK"))
            return CompletableFuture.completedFuture<Void>(null)
        }

        override fun onError(webSocket: WebSocket, error: Throwable) { acknowledgement.completeExceptionally(error) }
    }

    private fun mqttConnectPacket(clientId: String, credentials: JsonObject): ByteArray {
        fun encodedString(value: String): ByteArray {
            val bytes = value.toByteArray(Charsets.UTF_8)
            require(bytes.size <= 65_535 && '\u0000' !in value) { "MQTT CONNECT string exceeded its protocol budget" }
            return byteArrayOf((bytes.size shr 8).toByte(), bytes.size.toByte()) + bytes
        }
        // MQTT 3.1.1, username/password, clean session and 60-second keepalive; no anonymous fallback.
        val body = byteArrayOf(0, 4, 'M'.code.toByte(), 'Q'.code.toByte(), 'T'.code.toByte(), 'T'.code.toByte(),
            4, 0xC2.toByte(), 0, 60) + encodedString(clientId) + encodedString(requireNotNull(credentials.getString("username"))) +
            encodedString(requireNotNull(credentials.getString("password")))
        var remaining = body.size
        val length = mutableListOf<Byte>()
        do {
            val digit = remaining % 128
            remaining /= 128
            length.add((digit or (if (remaining > 0) 0x80 else 0)).toByte())
        } while (remaining > 0)
        return byteArrayOf(0x10) + length.toByteArray() + body
    }

    private fun projectRepositoryConfigMap(directory: Path) = runBlocking {
        var runtime: Vertx? = null
        var retriever: ConfigRetriever? = null
        var primaryFailure: Throwable? = null
        try {
            val vertx = Vertx.vertx().also { runtime = it }
            val store = ConfigStoreOptions().setType("file").setFormat("yaml").setConfig(JsonObject()
                .put("path", repository.resolve("k8s/configmap.yaml").toString()))
            val source = ConfigRetriever.create(vertx, ConfigRetrieverOptions().setScanPeriod(0).addStore(store))
                .also { retriever = it }
            val files = withTimeout(10_000) { source.config.coAwait().getJsonObject("data") }
            requireNotNull(files).fieldNames().forEach { name ->
                val target = directory.resolve(name).normalize()
                require(target.parent == directory) { "ConfigMap files must project directly into the mounted config directory" }
                Files.writeString(target, requireNotNull(files.getString(name)))
            }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val failures = withContext(NonCancellable) {
                mutableListOf<Throwable>().apply {
                    runCatching { withTimeout(10_000) { retriever?.close()?.coAwait() } }.onFailure { add(it) }
                    runCatching { withTimeout(10_000) { runtime?.close()?.coAwait() } }.onFailure { add(it) }
                }
            }
            if (failures.isNotEmpty()) {
                val cleanupFailure = failures.first().apply { failures.drop(1).forEach { addSuppressed(it) } }
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    private fun sha256(path: Path): String {
        val digest = MessageDigest.getInstance("SHA-256")
        Files.newInputStream(path).use { input ->
            val buffer = ByteArray(64 * 1024)
            while (true) {
                val count = input.read(buffer)
                if (count < 0) break
                digest.update(buffer, 0, count)
            }
        }
        return digest.digest().joinToString("") { "%02x".format(it) }
    }

    private data class CommandResult(val output: String, val exitCode: Int)

    private fun docker(label: String, arguments: List<String>, timeoutSeconds: Long = 30,
                       expectedExitCode: Int = 0, allowMissing: String? = null): CommandResult {
        val output = artifacts.resolve("${++commandNumber}-$label.log")
        val process = ProcessBuilder(listOf("docker") + arguments).directory(repository.toFile())
            .redirectErrorStream(true).redirectOutput(output.toFile()).start()
        var primaryFailure: Throwable? = null
        try {
            check(process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) { "Docker $label exceeded ${timeoutSeconds}s; see $output" }
            val text = Files.readString(output)
            check(process.exitValue() == expectedExitCode || (allowMissing != null && text.contains(allowMissing, ignoreCase = true))) {
                "Docker $label exited ${process.exitValue()}, expected $expectedExitCode; see $output"
            }
            return CommandResult(text, process.exitValue())
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val failures = mutableListOf<Throwable>()
            if (process.isAlive) runCatching {
                process.destroyForcibly()
                check(process.waitFor(5, TimeUnit.SECONDS)) { "Docker $label client process did not terminate" }
            }.onFailure { failures.add(it) }
            listOf(process.outputStream, process.inputStream, process.errorStream).forEach { stream ->
                runCatching { stream.close() }.onFailure { failures.add(it) }
            }
            if (failures.isNotEmpty()) {
                val cleanupFailure = failures.first().apply { failures.drop(1).forEach { addSuppressed(it) } }
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }
}
