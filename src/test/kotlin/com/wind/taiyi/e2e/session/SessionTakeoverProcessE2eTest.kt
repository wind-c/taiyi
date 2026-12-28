package com.wind.taiyi.e2e.session

import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.storage.SessionOwner
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import java.io.DataInputStream
import java.io.BufferedReader
import java.io.File
import java.net.ConnectException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.net.SocketTimeoutException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit

@Tag("cluster-e2e")
@Execution(ExecutionMode.SAME_THREAD)
class SessionTakeoverProcessE2eTest {
    @Test
    fun `same client CONNECT on another broker closes the old network connection`(): Unit {
        val repository = Path.of("").toAbsolutePath().normalize()
        val runId = UUID.randomUUID().toString()
        val clientId = "session-takeover-$runId"
        val artifacts = Files.createDirectories(repository.resolve(".scratch/session-04e").resolve(runId))
        val privateDirectory = Files.createDirectory(artifacts.resolve("private"))
        val sockets = mutableListOf<Socket>()
        val nodes = mutableListOf<BrokerProcess>()
        val reservedPorts = mutableListOf<ServerSocket>()
        val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()
        var primaryFailure: Throwable? = null
        val manifest = JsonObject().put("runId", runId).put("processes", JsonArray())
        var closeGate: CloseGateControl? = null
        try {
            val jar = Files.list(repository.resolve("build/libs")).use { paths ->
                paths.filter { it.fileName.toString().endsWith("-all.jar") }.toList().single()
            }
            manifest.put("jar", jar.toString()).put("jarSHA256", sha256(jar))
            reservedPorts.addAll(reservePorts(IGNITE_PORTS))
            val ports = reservePorts(10).also { reservedPorts.addAll(it) }.map { it.localPort }
            reservedPorts.forEach { it.close() }
            reservedPorts.clear()
            manifest.put("ignitePorts", JsonArray(IGNITE_PORTS))
            val secret = UUID.randomUUID().toString() + UUID.randomUUID()
            val credentials = JsonObject().put("username", "operator-$runId").put("password", "session-$runId-A9!")
            val first = Node("session-a-$runId", ports.take(5), privateDirectory.resolve("node-a"))
            val second = Node("session-b-$runId", ports.drop(5), privateDirectory.resolve("node-b"))
            listOf(first, second).forEach { configure(it, secret) }

            val gate = CloseGateControl(runId, clientId, artifacts.resolve("close-gate.json"))
                .also { closeGate = it }
            start(first, jar, artifacts, gate).also { nodes.add(it) }
            awaitReady(http, nodes.single())
            gate.await("READY")
            val bootstrap = post(http, first.apiPort, "/api/bootstrap/admin", credentials)
            assertEquals(200, bootstrap.statusCode(), bootstrap.body())
            assertEquals(true, JsonObject(bootstrap.body()).getBoolean("success"))
            val login = post(http, first.apiPort, "/api/auth", credentials)
            assertEquals(200, login.statusCode(), login.body())
            val token = requireNotNull(JsonObject(login.body()).getString("token"))
            assertTrue(token.isNotBlank())

            start(second, jar, artifacts).also { nodes.add(it) }
            awaitReady(http, nodes.last())
            val expectedIds = setOf(first.id, second.id)
            listOf(first, second).forEach { node ->
                val topology = awaitMembers(http, node, token, expectedIds)
                Files.writeString(artifacts.resolve("${node.id}-members.json"), topology.encodePrettily())
            }

            val original = connect(first.mqttPort, clientId, sockets, expectedSessionPresent = false)
            gate.await("ARMED")
            awaitOnline(http, first, token, clientId)
            val topic = "session/recovery/$runId"
            val subscription = io.vertx.core.buffer.Buffer.buffer().appendShort(1)
                .appendShort(topic.length.toShort()).appendString(topic).appendByte(2)
            writePacket(original, 0x82, subscription.bytes)
            val subscriptionAck = readPacket(original)
            assertEquals(0x90, subscriptionAck.first)
            assertEquals(listOf(0, 1, 2), subscriptionAck.second.map { it.toInt() and 0xFF })

            val firstPublisher = connect(first.mqttPort, "publisher-a-$runId", sockets, expectedSessionPresent = false)
            val firstPayload = "unacknowledged"
            val publication = io.vertx.core.buffer.Buffer.buffer().appendShort(topic.length.toShort())
                .appendString(topic).appendShort(37).appendString(firstPayload)
            writePacket(firstPublisher, 0x32, publication.bytes)
            assertEquals(0x40, readPacket(firstPublisher).first)
            val originalPublish = readPacket(original)
            assertEquals(0x32, originalPublish.first)
            val originalBody = DataInputStream(originalPublish.second.inputStream())
            assertEquals(topic, originalBody.readUTF())
            val originalPacketId = originalBody.readUnsignedShort()
            assertTrue(originalPacketId in 1..65535)
            assertEquals(firstPayload, String(originalBody.readAllBytes(), Charsets.UTF_8))

            writePacket(firstPublisher, 0x34, io.vertx.core.buffer.Buffer.buffer()
                .appendShort(topic.length.toShort()).appendString(topic).appendShort(38).appendString("qos-two").bytes)
            assertEquals(0x50, readPacket(firstPublisher).first)
            writePacket(firstPublisher, 0x62, byteArrayOf(0, 38))
            assertEquals(0x70, readPacket(firstPublisher).first)
            val qosTwo = readPacket(original)
            assertEquals(0x34, qosTwo.first)
            val qosTwoBody = DataInputStream(qosTwo.second.inputStream())
            assertEquals(topic, qosTwoBody.readUTF())
            val qosTwoPacketId = qosTwoBody.readUnsignedShort()
            assertEquals("qos-two", String(qosTwoBody.readAllBytes(), Charsets.UTF_8))
            writePacket(original, 0x50, byteArrayOf((qosTwoPacketId shr 8).toByte(), qosTwoPacketId.toByte()))
            val pubrel = readPacket(original)
            assertEquals(0x62, pubrel.first)
            assertEquals(qosTwoPacketId, DataInputStream(pubrel.second.inputStream()).readUnsignedShort())
            // Leave QoS 1 waiting for PUBACK and QoS 2 waiting for PUBCOMP.
            val replacement = sendConnect(second.mqttPort, clientId, sockets)
            val observation = JsonObject().put("clientId", clientId)
                .put("firstNode", first.id).put("replacementNode", second.id)
                .put("firstConnack", "20020000")
            try {
                gate.await("HANDOFF")
                gate.await("CLOSED")
                assertFalse(original.isClosed, "The fixture must observe the old transport before closing it")
                try {
                    assertEquals(-1, original.getInputStream().read(),
                        "The predecessor transport must close while its acknowledgement is still held")
                    observation.put("oldConnection", "EOF")
                } catch (reset: SocketException) {
                    if (!reset.message.orEmpty().contains("connection reset", ignoreCase = true)) throw reset
                    observation.put("oldConnection", "connection reset")
                }
                replacement.soTimeout = 500
                try {
                    val prematureByte = replacement.getInputStream().read()
                    throw AssertionError("Replacement sent byte $prematureByte before predecessor close acknowledgement")
                } catch (_: SocketTimeoutException) {
                    observation.put("noConnackWhileCloseHeld", true)
                } finally {
                    replacement.soTimeout = 5_000
                }
                gate.release()
                gate.await("RELEASED")
                gate.await("HANDOFF_REPLY")
                readConnack(replacement, expectedSessionPresent = true)
                observation.put("replacementConnack", "20020100").put("strictCloseOrder", true)
                awaitOnline(http, second, token, clientId)
                val replayHeaders = mutableSetOf<Int>()
                repeat(2) {
                    val replayed = readPacket(replacement)
                    assertTrue(replayHeaders.add(replayed.first), "Each restored exchange must replay exactly once")
                    val replayBody = DataInputStream(replayed.second.inputStream())
                    when (replayed.first) {
                        0x3A -> {
                            assertEquals(topic, replayBody.readUTF())
                            assertEquals(originalPacketId, replayBody.readUnsignedShort(), "Resume must preserve the packet identifier")
                            assertEquals(firstPayload, String(replayBody.readAllBytes(), Charsets.UTF_8))
                            writePacket(replacement, 0x40, byteArrayOf((originalPacketId shr 8).toByte(), originalPacketId.toByte()))
                        }
                        0x62 -> {
                            assertEquals(qosTwoPacketId, replayBody.readUnsignedShort(), "Resume must retransmit PUBREL with the old packet identifier")
                            writePacket(replacement, 0x70, byteArrayOf((qosTwoPacketId shr 8).toByte(), qosTwoPacketId.toByte()))
                        }
                        else -> throw AssertionError("Unexpected replay header ${replayed.first}")
                    }
                }
                assertEquals(setOf(0x3A, 0x62), replayHeaders)
                observation.put("outboundReplay", "same packet ids, DUP PUBLISH and PUBREL")

                val secondPublisher = connect(second.mqttPort, "publisher-b-$runId", sockets, expectedSessionPresent = false)
                val secondPayload = "after-takeover"
                writePacket(secondPublisher, 0x30, io.vertx.core.buffer.Buffer.buffer()
                    .appendShort(topic.length.toShort()).appendString(topic).appendString(secondPayload).bytes)
                val resumedDelivery = readPacket(replacement)
                assertEquals(0x30, resumedDelivery.first)
                val deliveryBody = DataInputStream(resumedDelivery.second.inputStream())
                assertEquals(topic, deliveryBody.readUTF())
                assertEquals(secondPayload, String(deliveryBody.readAllBytes(), Charsets.UTF_8),
                    "Restored subscriptions must receive from a publisher on B without another SUBSCRIBE")
                observation.put("restoredLocalSubscription", true)
                observation.put("takeoverConfirmed", true)
            } catch (timeout: SocketTimeoutException) {
                observation.put("failure", "read timeout").put("takeoverConfirmed", false)
                throw AssertionError("The replacement must replay its exchange, restore delivery and close the predecessor", timeout)
            } finally {
                Files.writeString(artifacts.resolve("takeover.json"), observation.encodePrettily())
            }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val interrupted = Thread.interrupted()
            val failures = mutableListOf<Throwable>()
            fun finish(action: () -> Unit) { runCatching(action).onFailure { failures.add(it) } }
            closeGate?.let { gate -> finish { gate.close() } }
            reservedPorts.asReversed().forEach { socket -> finish { socket.close() } }
            sockets.asReversed().forEach { socket -> finish { socket.close() } }
            nodes.asReversed().forEach { node ->
                finish { terminate(node) }
                finish {
                    manifest.getJsonArray("processes").add(JsonObject().put("nodeId", node.node.id)
                        .put("pid", node.process.pid()).put("alive", node.process.isAlive)
                        .put("exitCode", if (node.process.isAlive) null else node.process.exitValue())
                        .put("forceRequested", node.forceRequested).put("ports", JsonArray(node.node.ports)))
                }
            }
            finish {
                http.shutdownNow()
                check(http.awaitTermination(Duration.ofSeconds(5))) { "Session process HTTP client did not terminate" }
            }
            if (nodes.none { it.process.isAlive }) finish {
                check(privateDirectory.toRealPath().parent == artifacts.toRealPath())
                Files.walk(privateDirectory).use { paths ->
                    paths.sorted(Comparator.reverseOrder()).forEach { Files.delete(it) }
                }
            }
            finish { Files.writeString(artifacts.resolve("processes.json"), manifest.encodePrettily()) }
            if (interrupted) Thread.currentThread().interrupt()
            if (failures.isNotEmpty()) {
                val cleanupFailure = IllegalStateException("Session process fixture cleanup failed", failures.first()).apply {
                    failures.drop(1).forEach { addSuppressed(it) }
                }
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    @Test
    fun `a crashed owner is taken over only after Ignite membership proves the incarnation is gone`(): Unit {
        val repository = Path.of("").toAbsolutePath().normalize()
        val runId = UUID.randomUUID().toString()
        val clientId = "session-crash-$runId"
        val artifacts = Files.createDirectories(repository.resolve(".scratch/session-04e").resolve(runId))
        val privateDirectory = Files.createDirectory(artifacts.resolve("private"))
        val sockets = mutableListOf<Socket>()
        val nodes = mutableListOf<BrokerProcess>()
        val reservedPorts = mutableListOf<ServerSocket>()
        val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()
        var primaryFailure: Throwable? = null
        try {
            val jar = Files.list(repository.resolve("build/libs")).use { paths ->
                paths.filter { it.fileName.toString().endsWith("-all.jar") }.toList().single()
            }
            reservedPorts.addAll(reservePorts(IGNITE_PORTS))
            val ports = reservePorts(10).also { reservedPorts.addAll(it) }.map { it.localPort }
            reservedPorts.forEach { it.close() }
            reservedPorts.clear()
            val secret = UUID.randomUUID().toString() + UUID.randomUUID()
            val credentials = JsonObject().put("username", "operator-$runId").put("password", "session-$runId-A9!")
            val first = Node("session-crash-a-$runId", ports.take(5), privateDirectory.resolve("node-a"))
            val second = Node("session-crash-b-$runId", ports.drop(5), privateDirectory.resolve("node-b"))
            listOf(first, second).forEach { configure(it, secret) }

            val firstProcess = start(first, jar, artifacts).also { nodes.add(it) }
            awaitReady(http, firstProcess)
            val bootstrap = post(http, first.apiPort, "/api/bootstrap/admin", credentials)
            assertEquals(200, bootstrap.statusCode(), bootstrap.body())
            val login = post(http, first.apiPort, "/api/auth", credentials)
            assertEquals(200, login.statusCode(), login.body())
            val token = requireNotNull(JsonObject(login.body()).getString("token"))

            val secondProcess = start(second, jar, artifacts).also { nodes.add(it) }
            awaitReady(http, secondProcess)
            val expectedIds = setOf(first.id, second.id)
            listOf(first, second).forEach { awaitMembers(http, it, token, expectedIds) }

            val original = connect(first.mqttPort, clientId, sockets, expectedSessionPresent = false)
            awaitOnline(http, first, token, clientId)

            // Simulate a process crash. The old broker cannot send a physical close
            // acknowledgement, so takeover must wait for Ignite's exact node incarnation
            // to disappear before activating a replacement owner.
            firstProcess.forceRequested = true
            firstProcess.process.destroyForcibly()
            check(firstProcess.process.waitFor(30, TimeUnit.SECONDS)) { "Crashed broker did not terminate" }
            assertTrue(!firstProcess.process.isAlive)
            runCatching { original.close() }
            awaitOnlyMember(http, secondProcess, token, second.id)

            // Cache rebalancing and the node-left callback are independent Ignite phases. Retry
            // the CONNECT within the claim window after membership proof; every failed attempt
            // must still be rejected without activating a partial owner.
            val takeoverDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25)
            var replacement: Socket? = null
            var lastFailure: Throwable? = null
            while (replacement == null && System.nanoTime() < takeoverDeadline) {
                val candidate = runCatching { sendConnect(second.mqttPort, clientId, sockets) }.getOrThrow()
                try {
                    readConnack(candidate, expectedSessionPresent = true)
                    replacement = candidate
                } catch (failure: Throwable) {
                    lastFailure = failure
                    runCatching { candidate.close() }
                    Thread.sleep(250)
                }
            }
            val recovered = checkNotNull(replacement) {
                "Crashed owner was not recoverable after membership proof: $lastFailure"
            }
            awaitOnline(http, second, token, clientId)
            assertTrue(!recovered.isClosed)
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val interrupted = Thread.interrupted()
            val failures = mutableListOf<Throwable>()
            fun finish(action: () -> Unit) { runCatching(action).onFailure { failures.add(it) } }
            reservedPorts.asReversed().forEach { socket -> finish { socket.close() } }
            sockets.asReversed().forEach { socket -> finish { socket.close() } }
            nodes.asReversed().forEach { node -> finish { terminate(node) } }
            finish {
                http.shutdownNow()
                check(http.awaitTermination(Duration.ofSeconds(5))) { "Session process HTTP client did not terminate" }
            }
            if (nodes.none { it.process.isAlive }) finish {
                check(privateDirectory.toRealPath().parent == artifacts.toRealPath())
                Files.walk(privateDirectory).use { paths ->
                    paths.sorted(Comparator.reverseOrder()).forEach { Files.delete(it) }
                }
            }
            if (interrupted) Thread.currentThread().interrupt()
            if (failures.isNotEmpty()) {
                val cleanupFailure = IllegalStateException("Session crash fixture cleanup failed", failures.first()).apply {
                    failures.drop(1).forEach { addSuppressed(it) }
                }
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    private data class Node(val id: String, val ports: List<Int>, val directory: Path) {
        val mqttPort: Int get() = ports[0]
        val websocketPort: Int get() = ports[1]
        val apiPort: Int get() = ports[2]
        val healthPort: Int get() = ports[3]
        val eventBusPort: Int get() = ports[4]
    }

    private data class BrokerProcess(val node: Node, val process: Process, var forceRequested: Boolean = false)

    private class CloseGateControl(val nonce: String, val clientId: String, private val evidence: Path) : AutoCloseable {
        private val server = ServerSocket().apply {
            reuseAddress = false
            bind(InetSocketAddress("127.0.0.1", 0))
            soTimeout = 10_000
        }
        val port: Int get() = server.localPort
        private var socket: Socket? = null
        private var input: BufferedReader? = null
        private var owner: SessionOwner? = null
        private var released = false
        private val received = mutableMapOf<String, JsonObject>()
        private val events = JsonArray()

        fun await(expected: String): JsonObject {
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
            if (socket == null) {
                val accepted = server.accept().also { socket = it }
                input = accepted.getInputStream().bufferedReader(Charsets.UTF_8)
            }
            while (true) {
                received[expected]?.let { return it }
                val line = StringBuilder()
                while (true) {
                    val remaining = deadline - System.nanoTime()
                    check(remaining > 0) { "Timed out waiting for close gate $expected" }
                    requireNotNull(socket).soTimeout = TimeUnit.NANOSECONDS.toMillis(remaining).coerceAtLeast(1).toInt()
                    val character = requireNotNull(input).read()
                    check(character != -1) { "Child control closed before $expected" }
                    if (character == '\n'.code) break
                    check(line.length < 16_384) { "Child close gate event is too large" }
                    line.append(character.toChar())
                }
                val message = JsonObject(line.toString())
                events.add(message)
                check(message.getString("nonce") == nonce) { "Child control nonce does not match" }
                val event = requireNotNull(message.getString("event"))
                check(event != "FAILED") { "Child close gate failed: ${message.getString("reason")}" }
                check(event in setOf("READY", "ARMED", "HANDOFF", "CLOSED", "RELEASED", "HANDOFF_REPLY")) {
                    "Unexpected child close gate event $event"
                }
                check(event !in received) { "Duplicate child close gate event $event" }
                if (event != "READY") {
                    val current = SessionOwnerJson.decode(requireNotNull(message.getJsonObject("owner")))
                    check(current.clientId == clientId) { "Close gate addressed another client" }
                    if (event == "ARMED") {
                        check("READY" in received) { "Close gate armed before READY" }
                        owner = current
                    } else check(current == owner) { "Close gate event addressed another owner" }
                }
                when (event) {
                    "HANDOFF" -> check(!message.getString("replyAddress").isNullOrBlank()) { "Missing real handoff reply address" }
                    "CLOSED" -> {
                        check("HANDOFF" in received) { "Native close preceded the real handoff request" }
                        check(requireNotNull(message.getLong("closedAtMillis")) > 0L)
                    }
                    "RELEASED" -> {
                        check(released) { "Child released close acknowledgement without authorization" }
                        check(message.getLong("closedAtMillis") == received["CLOSED"]?.getLong("closedAtMillis"))
                    }
                    "HANDOFF_REPLY" -> {
                        check(released && message.getBoolean("releasedSnapshot") == true) {
                            "Successful handoff reply preceded close acknowledgement release"
                        }
                        check(message.getBoolean("body") == true) { "Real handoff did not succeed" }
                        check(message.getString("replyAddress") == received["HANDOFF"]?.getString("replyAddress")) {
                            "Reply does not belong to the observed real handoff request"
                        }
                    }
                }
                received[event] = message
            }
        }

        fun release() {
            if (released) return
            check("CLOSED" in received) { "Cannot release before observing native close" }
            val command = JsonObject().put("command", "RELEASE").put("nonce", nonce)
                .put("owner", SessionOwnerJson.encode(requireNotNull(owner)))
            events.add(command)
            released = true
            requireNotNull(socket).getOutputStream().write((command.encode() + "\n").toByteArray(Charsets.UTF_8))
        }

        override fun close() {
            val failures = mutableListOf<Throwable>()
            fun finish(action: () -> Unit) { runCatching(action).onFailure { failures.add(it) } }
            // Release first; if CLOSED has not arrived, EOF instructs the child to release any later close.
            if ("CLOSED" in received) finish {
                release()
                await("RELEASED")
                await("HANDOFF_REPLY")
            }
            finish { socket?.close() }
            finish { server.close() }
            finish { Files.writeString(evidence, JsonObject().put("events", events).encodePrettily()) }
            if (failures.isNotEmpty()) throw IllegalStateException("Close gate cleanup failed", failures.first()).apply {
                failures.drop(1).forEach(::addSuppressed)
            }
        }
    }

    private fun configure(node: Node, secret: String) {
        val config = Files.createDirectories(node.directory.resolve("config"))
        fun file(name: String, section: String, value: JsonObject) {
            Files.writeString(config.resolve(name), JsonObject().put(section, value).encodePrettily())
        }
        file("vertx.yaml", "vertx", JsonObject().put("eventLoopPoolSize", 2).put("workerPoolSize", 8)
            .put("storageType", "ignite").put("preferNativeTransport", false)
            .put("blockingTasks", JsonObject().put("maxConcurrent", 4).put("maxQueued", 32))
            .put("eventBus", JsonObject().put("host", "127.0.0.1").put("port", node.eventBusPort)
                .put("clusterPublicHost", "127.0.0.1").put("clusterPublicPort", node.eventBusPort))
            .put("cluster", JsonObject().put("enabled", true).put("nodeId", node.id).put("ha", false)
                .put("quorumSize", 1).put("clusterManager", "ignite").put("clusterMode", "full")))
        val deployments = JsonObject()
        listOf("main", "connection", "remote", "sharding", "api", "rules").forEach { name ->
            deployments.put(name, JsonObject().put("instances", 1).put("ha", false))
        }
        file("verticles.yaml", "verticles", deployments)
        file("mqtt.yaml", "mqtt", JsonObject().put("allowAnonymous", true).put("checkAuthorization", false)
            .put("maxConnections", 8).put("connectionTimeout", 10_000).put("maxClientIdLength", 128)
            .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", node.mqttPort)
                .put("ssl", JsonObject().put("enabled", false)))
            .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", node.websocketPort)
                .put("path", "/mqtt").put("ssl", JsonObject().put("enabled", false)))
            .put("rateLimit", JsonObject().put("enabled", false)))
        file("api.yaml", "api", JsonObject().put("port", node.apiPort)
            .put("ssl", JsonObject().put("enabled", false)).put("cors", JsonObject().put("enabled", false))
            .put("rateLimit", JsonObject().put("enabled", false))
            .put("jwt", JsonObject().put("secret", secret).put("expirationTime", 3_600_000)))
        file("health.yaml", "health", JsonObject().put("enabled", true).put("port", node.healthPort)
            .put("path", "/health").put("readyPath", "/ready").put("timeoutMs", 3000)
            .put("cacheSeconds", 0).put("detailedOutput", false))
        file("ignite_cluster.yaml", "igniteCluster", JsonObject().put("instanceName", node.id)
            .put("clientMode", false).put("peerClassLoadingEnabled", false).put("metricsLogFrequency", 0)
            .put("authenticationEnabled", false)
            .put("discoverySpi", JsonObject().put("type", "IP")
                .put("ipAddresses", JsonArray(listOf("127.0.0.1:47500", "127.0.0.1:47501"))))
            .put("dataStorageConfiguration", JsonObject().put("defaultDataRegionConfiguration", JsonObject()
                .put("name", "default").put("initialSize", 32L * 1024 * 1024)
                .put("maxSize", 256L * 1024 * 1024).put("persistenceEnabled", false).put("metricsEnabled", false))))
        file("security.yaml", "security", JsonObject()
            .put("authentication", JsonObject().put("providers", JsonArray()))
            .put("authorization", JsonObject().put("enabled", false)))
        file("metrics.yaml", "metrics", JsonObject().put("enabled", false))
        file("tracing.yaml", "tracing", JsonObject().put("enabled", false))
        file("logging.yaml", "logging", JsonObject().put("level", JsonObject().put("com.wind.taiyi", "INFO"))
            .put("appenders", JsonObject().put("file", JsonObject().put("enabled", false))))
    }

    private fun start(node: Node, jar: Path, artifacts: Path, gate: CloseGateControl? = null): BrokerProcess {
        val java = Path.of(System.getProperty("java.home"), "bin", if (System.getProperty("os.name").startsWith("Windows")) "java.exe" else "java")
        val launch = if (gate == null) listOf("-jar", jar.toString()) else {
            // Only the launcher comes from test output; production classes and dependencies come from this fat jar.
            val launcher = Path.of(SessionTakeoverTestBroker::class.java.protectionDomain.codeSource.location.toURI())
            listOf("-D${SessionTakeoverTestBroker.CONTROL_PORT_PROPERTY}=${gate.port}",
                "-D${SessionTakeoverTestBroker.NONCE_PROPERTY}=${gate.nonce}",
                "-D${SessionTakeoverTestBroker.CLIENT_ID_PROPERTY}=${gate.clientId}",
                "-cp", "$launcher${File.pathSeparator}$jar", SessionTakeoverTestBroker::class.java.name)
        }
        val command = listOf(java.toString(), "-Xms256m", "-Xmx512m", "-XX:MaxDirectMemorySize=512m",
            "-XX:ActiveProcessorCount=2", "-Djava.net.preferIPv4Stack=true", "-DIGNITE_LOCAL_HOST=127.0.0.1",
            "-DIGNITE_UPDATE_NOTIFIER=false", "-Denvironment=development",
            "-Dconfig.dir=${node.directory.resolve("config")}") + MODULE_OPENS + launch
        val builder = ProcessBuilder(command).directory(node.directory.toFile()).redirectErrorStream(true)
            .redirectOutput(artifacts.resolve("${node.id}.log").toFile())
        builder.environment()["IGNITE_WORK_DIR"] = node.directory.resolve("ignite-work").toString()
        return BrokerProcess(node, builder.start())
    }

    private fun awaitReady(http: HttpClient, node: BrokerProcess) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120)
        while (System.nanoTime() < deadline) {
            check(node.process.isAlive) { "Broker ${node.node.id} exited ${node.process.exitValue()} before readiness" }
            val response = try {
                get(http, node.node.healthPort, "/ready")
            } catch (_: ConnectException) {
                null
            } catch (_: HttpTimeoutException) {
                null
            }
            if (response != null) {
                check(response.statusCode() == 200 || response.statusCode() == 503) { response.body() }
                if (response.statusCode() == 200) {
                    assertEquals("UP", JsonObject(response.body()).getString("status"))
                    return
                }
            }
            Thread.sleep(100)
        }
        throw AssertionError("Broker ${node.node.id} did not become ready; see its owned process log")
    }

    private fun awaitMembers(http: HttpClient, node: Node, token: String, expectedIds: Set<String>): JsonObject {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        while (System.nanoTime() < deadline) {
            val response = get(http, node.apiPort, "/api/cluster/nodes", token)
            assertEquals(200, response.statusCode(), response.body())
            val body = JsonObject(response.body())
            val members = requireNotNull(body.getJsonArray("nodes")).map { it as JsonObject }
            val ids = members.map { it.getString("id") }.toSet()
            check(expectedIds.containsAll(ids)) { "The private test joined an unexpected Ignite member: $ids" }
            if (ids == expectedIds) {
                assertEquals(2, members.size)
                assertEquals(listOf(node.id), members.filter { it.getBoolean("current") == true }.map { it.getString("id") })
                return body
            }
            Thread.sleep(100)
        }
        throw AssertionError("Broker ${node.id} did not report the two expected private members")
    }

    private fun awaitOnlyMember(http: HttpClient, process: BrokerProcess, token: String, expectedId: String) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
        while (System.nanoTime() < deadline) {
            check(process.process.isAlive) { "Broker ${process.node.id} exited while waiting for the failed member" }
            val response = get(http, process.node.apiPort, "/api/cluster/nodes", token)
            assertEquals(200, response.statusCode(), response.body())
            val body = JsonObject(response.body())
            val members = requireNotNull(body.getJsonArray("nodes")).map { it as JsonObject }
            if (members.map { it.getString("id") }.toSet() == setOf(expectedId)) {
                assertEquals(listOf(expectedId), members.filter { it.getBoolean("current") == true }
                    .map { it.getString("id") })
                return
            }
            Thread.sleep(100)
        }
        throw AssertionError("Broker ${process.node.id} did not observe failed member $expectedId leaving the cluster")
    }

    private fun awaitOnline(http: HttpClient, node: Node, token: String, clientId: String) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) {
            val response = get(http, node.apiPort, "/api/user/$clientId/status", token)
            if (response.statusCode() == 200) {
                val state = JsonObject(response.body())
                assertEquals(clientId, state.getString("clientId"))
                if (state.getBoolean("online") == true) return
            } else check(response.statusCode() == 404) { "Unexpected management status: ${response.statusCode()} ${response.body()}" }
            Thread.sleep(20)
        }
        throw AssertionError("Accepted MQTT client did not become visible through management HTTP")
    }

    private fun get(http: HttpClient, port: Int, path: String, token: String? = null): HttpResponse<String> {
        val request = HttpRequest.newBuilder(URI("http://127.0.0.1:$port$path")).timeout(Duration.ofSeconds(3))
        token?.let { request.header("Authorization", "Bearer $it") }
        return http.send(request.GET().build(), HttpResponse.BodyHandlers.ofString())
    }

    private fun post(http: HttpClient, port: Int, path: String, body: JsonObject): HttpResponse<String> =
        http.send(HttpRequest.newBuilder(URI("http://127.0.0.1:$port$path")).timeout(Duration.ofSeconds(10))
            .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body.encode())).build(),
            HttpResponse.BodyHandlers.ofString())

    private fun connect(port: Int, clientId: String, sockets: MutableList<Socket>, expectedSessionPresent: Boolean): Socket {
        return sendConnect(port, clientId, sockets).also { readConnack(it, expectedSessionPresent) }
    }

    private fun sendConnect(port: Int, clientId: String, sockets: MutableList<Socket>): Socket {
        val socket = Socket().also { sockets.add(it) }
        socket.soTimeout = 5_000
        socket.connect(InetSocketAddress("127.0.0.1", port), 5_000)
        val id = clientId.toByteArray(Charsets.UTF_8)
        val body = byteArrayOf(0, 4, 77, 81, 84, 84, 4, 0, 0, 60, (id.size shr 8).toByte(), id.size.toByte()) + id
        check(body.size < 128)
        // MQTT 3.1.1 Clean Session=false, no Will or credentials; development mode is explicit.
        socket.getOutputStream().write(byteArrayOf(0x10, body.size.toByte()) + body)
        return socket
    }

    private fun readConnack(socket: Socket, expectedSessionPresent: Boolean) {
        val input = DataInputStream(socket.getInputStream())
        val acknowledgement = ByteArray(4).also(input::readFully).map { it.toInt() and 0xFF }
        assertEquals(listOf(0x20, 0x02, if (expectedSessionPresent) 1 else 0, 0), acknowledgement,
            "The real broker must return a successful persistent-session CONNACK")
    }

    private fun writePacket(socket: Socket, header: Int, body: ByteArray) {
        require(body.size < 128) { "The fixture only sends short MQTT packets" }
        socket.getOutputStream().write(byteArrayOf(header.toByte(), body.size.toByte()) + body)
    }

    private fun readPacket(socket: Socket): Pair<Int, ByteArray> {
        val input = DataInputStream(socket.getInputStream())
        val header = input.readUnsignedByte()
        var size = 0
        var multiplier = 1
        var digit: Int
        do {
            require(multiplier <= 128 * 128 * 128) { "Invalid MQTT remaining length" }
            digit = input.readUnsignedByte()
            size += (digit and 0x7F) * multiplier
            multiplier *= 128
        } while (digit and 0x80 != 0)
        require(size <= 1_048_576) { "Unexpectedly large MQTT test response" }
        return header to ByteArray(size).also(input::readFully)
    }

    private fun terminate(node: BrokerProcess) {
        var failure: Throwable? = null
        try {
            if (node.process.isAlive) {
                node.process.destroy()
                node.process.waitFor(30, TimeUnit.SECONDS)
            }
        } catch (problem: Throwable) {
            failure = problem
            throw problem
        } finally {
            val failures = mutableListOf<Throwable>()
            if (node.process.isAlive) runCatching {
                node.forceRequested = true
                node.process.destroyForcibly()
                check(node.process.waitFor(10, TimeUnit.SECONDS)) { "Owned broker process ${node.process.pid()} did not terminate" }
            }.onFailure { failures.add(it) }
            runCatching { check(!node.process.isAlive) { "Owned broker process remained alive" } }
                .onFailure { failures.add(it) }
            listOf(node.process.outputStream, node.process.inputStream, node.process.errorStream).forEach { stream ->
                runCatching { stream.close() }.onFailure { failures.add(it) }
            }
            if (failures.isNotEmpty()) {
                val cleanup = IllegalStateException("Could not clean up owned broker process", failures.first()).apply {
                    failures.drop(1).forEach { addSuppressed(it) }
                }
                failure?.addSuppressed(cleanup) ?: throw cleanup
            }
        }
    }

    private fun reservePorts(count: Int): List<ServerSocket> = reservePorts(List(count) { 0 })

    private fun reservePorts(ports: List<Int>): List<ServerSocket> {
        val reserved = mutableListOf<ServerSocket>()
        try {
            ports.forEach { port ->
                val socket = ServerSocket().also { reserved.add(it) }
                socket.reuseAddress = false
                socket.bind(InetSocketAddress("127.0.0.1", port))
            }
            return reserved
        } catch (failure: Throwable) {
            reserved.forEach { socket -> runCatching { socket.close() }.onFailure { failure.addSuppressed(it) } }
            throw IllegalStateException("Session process test requires exclusive Ignite ports $ports; no brokers were started", failure)
        }
    }

    private fun sha256(path: Path): String {
        val digest = MessageDigest.getInstance("SHA-256")
        Files.newInputStream(path).use { input ->
            val bytes = ByteArray(64 * 1024)
            while (true) {
                val count = input.read(bytes)
                if (count < 0) break
                digest.update(bytes, 0, count)
            }
        }
        return digest.digest().joinToString("") { "%02x".format(it) }
    }

    companion object {
        // The production Ignite configuration currently exposes only the peer seed list.
        // Reserve its actual native port defaults before starting either application process.
        private val IGNITE_PORTS = listOf(47500, 47501, 47100, 47101)
        private val MODULE_OPENS = listOf("java.io", "java.nio", "java.util", "java.lang.invoke", "java.lang", "sun.nio.ch", "java.time", "java.math")
            .map { "--add-opens=java.base/$it=ALL-UNNAMED" } + "--add-opens=java.sql/java.sql=ALL-UNNAMED"
    }
}
