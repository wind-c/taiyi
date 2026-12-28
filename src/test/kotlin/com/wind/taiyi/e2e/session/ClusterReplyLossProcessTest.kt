package com.wind.taiyi.e2e.session

import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import com.wind.taiyi.Application
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.verticles.sharding.SubscriptionShardingVerticle
import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.Execution
import org.junit.jupiter.api.parallel.ExecutionMode
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.slf4j.LoggerFactory
import java.io.BufferedReader
import java.io.DataInputStream
import java.io.File
import java.net.ConnectException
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
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.time.Duration
import java.util.Base64
import java.util.UUID
import java.util.concurrent.TimeUnit

@Tag("cluster-e2e")
@Execution(ExecutionMode.SAME_THREAD)
class ClusterReplyLossProcessTest {
    @Test
    // 丢弃首个成功回复后，发布端等待重试成功再确认，目标端只接受一次交换。
    fun `ordinary cluster reply loss retries once without accepting a second outbound exchange after PUBACK`(): Unit {
        val repository = Path.of("").toAbsolutePath().normalize()
        val nonce = UUID.randomUUID().toString()
        val publisherId = "reply-source-$nonce"
        val subscriberId = "reply-target-$nonce"
        val topic = "ordinary/reply-loss/$nonce"
        val payload = "ordinary-$nonce"
        val artifacts = Files.createDirectories(repository.resolve(".scratch/cluster-reply-loss").resolve(nonce))
        val privateDirectory = Files.createDirectory(artifacts.resolve("private"))
        val processes = mutableListOf<BrokerProcess>()
        val sockets = mutableListOf<Socket>()
        val reservations = mutableListOf<ServerSocket>()
        val controls = mutableListOf<Control>()
        val tcp = JsonArray()
        val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()
        val manifest = JsonObject().put("nonce", nonce).put("mode", "full").put("qos", 1)
            .put("topic", topic).put("publisherId", publisherId).put("subscriberId", subscriberId)
            .put("processes", JsonArray())
        var primaryFailure: Throwable? = null
        try {
            val jar = Files.list(repository.resolve("build/libs")).use { files ->
                files.filter { it.fileName.toString().endsWith("-all.jar") }.toList().single()
            }
            manifest.put("jar", jar.toString()).put("jarSHA256", sha256(jar))
            reservations.addAll(reservePorts(listOf(47500, 47501, 47100, 47101)))
            val ports = reservePorts(List(10) { 0 }).also { reservations.addAll(it) }.map { it.localPort }
            reservations.forEach { it.close() }
            reservations.clear()
            val source = Node("reply-a-$nonce", ports.take(5), privateDirectory.resolve("source"))
            val target = Node("reply-b-$nonce", ports.drop(5), privateDirectory.resolve("target"))
            val secret = UUID.randomUUID().toString() + UUID.randomUUID()
            listOf(source, target).forEach { configure(it, secret) }
            val sourceControl = Control(nonce, "source", source.id, publisherId, artifacts.resolve("source-control.json"))
                .also { controls.add(it) }
            val targetControl = Control(nonce, "target", target.id, subscriberId, artifacts.resolve("target-control.json"))
                .also { controls.add(it) }
            start(source, target.id, publisherId, publisherId, topic, payload, jar, sourceControl)
                .also { processes.add(it) }
            awaitReady(http, processes.single())
            sourceControl.await("READY")
            val credentials = JsonObject().put("username", "operator-$nonce").put("password", "reply-$nonce-A9!")
            val bootstrap = post(http, source.apiPort, "/api/bootstrap/admin", credentials)
            assertEquals(200, bootstrap.statusCode(), bootstrap.body())
            assertEquals(true, JsonObject(bootstrap.body()).getBoolean("success"))
            val login = post(http, source.apiPort, "/api/auth", credentials)
            assertEquals(200, login.statusCode(), login.body())
            val token = requireNotNull(JsonObject(login.body()).getString("token"))
            start(target, target.id, subscriberId, publisherId, topic, payload, jar, targetControl)
                .also { processes.add(it) }
            awaitReady(http, processes.last())
            targetControl.await("READY")
            listOf(source, target).forEach { node ->
                Files.writeString(artifacts.resolve("${node.id}-members.json"),
                    awaitMembers(http, node, token, setOf(source.id, target.id)).encodePrettily())
            }

            val subscriber = connect(target.mqttPort, subscriberId, sockets, tcp)
            val targetArmed = targetControl.await("ARMED")
            val publisher = connect(source.mqttPort, publisherId, sockets, tcp)
            val sourceArmed = sourceControl.await("ARMED")
            manifest.put("sourceOwner", sourceArmed.getJsonObject("owner"))
                .put("targetOwner", targetArmed.getJsonObject("owner"))
            assertEquals(source.id, sourceArmed.getString("nodeId"))
            assertEquals(target.id, targetArmed.getString("nodeId"))
            assertEquals(sourceArmed.getString("nodeBootId"),
                sourceArmed.getJsonObject("owner").getString("nodeBootId"))
            assertEquals(targetArmed.getString("nodeBootId"),
                targetArmed.getJsonObject("owner").getString("nodeBootId"))
            writePacket(subscriber, subscriberId, 0x82, Buffer.buffer().appendShort(1)
                .appendShort(topic.length.toShort()).appendString(topic).appendByte(1).bytes, tcp)
            val suback = readPacket(subscriber, subscriberId, tcp)
            assertEquals(0x90, suback.first)
            assertEquals(listOf(0, 1, 1), suback.second.map { it.toInt() and 0xff })

            // 发布者只发送一次普通 QoS 1 PUBLISH，后续重试由 broker 发起。
            writePacket(publisher, publisherId, 0x32, Buffer.buffer().appendShort(topic.length.toShort())
                .appendString(topic).appendShort(37).appendString(payload).bytes, tcp)
            val firstRequest = targetControl.await("FIRST_REQUEST")
            val droppedReply = targetControl.await("FIRST_REPLY_DROPPED")
            assertEquals(firstRequest.getString("replyAddress"), droppedReply.getString("replyAddress"))
            assertEquals(true, droppedReply.getJsonObject("response").getBoolean("success"))
            val firstDelivery = readPacket(subscriber, subscriberId, tcp)
            assertEquals(0x32, firstDelivery.first)
            val packetId = assertPublication(firstDelivery, topic, payload)
            targetControl.command("OBSERVE_FIRST", JsonObject().put("packetId", packetId))
            val accepted = targetControl.await("FIRST_ACCEPTED")
            assertEquals(listOf(packetId), accepted.getJsonArray("outboundPacketIds").map { (it as Number).toInt() })
            writePacket(subscriber, subscriberId, 0x40, packetIdBytes(packetId), tcp)

            val retry = targetControl.await("SECOND_HELD")
            assertEquals(firstRequest.getJsonObject("envelope"), retry.getJsonObject("envelope"))
            assertTrue(firstRequest.getString("replyAddress") != retry.getString("replyAddress"),
                "The second delivery must be a new EventBus request, retaining the same publication identity")
            val envelope = requireNotNull(retry.getJsonObject("envelope"))
            assertEquals(source.id, envelope.getString("nodeId"))
            assertEquals(target.id, envelope.getString("targetNodeId"))
            assertEquals(publisherId, envelope.getString("clientId"))
            assertEquals(topic, envelope.getString("actualTopic"))
            assertTrue(envelope.getLong("sequence") > 0)
            assertEquals(null, envelope.getValue("publicationId"))
            assertEquals(null, envelope.getValue("durablePublication"))
            assertEquals(targetArmed.getJsonObject("owner"),
                envelope.getJsonObject("subscriberOwners").getJsonObject(subscriberId))

            val publisherReadTimeout = publisher.soTimeout
            try {
                publisher.soTimeout = 200
                assertThrows(SocketTimeoutException::class.java, { publisher.getInputStream().read() },
                    "Publisher received MQTT data or EOF while the retry was held")
            } finally {
                publisher.soTimeout = publisherReadTimeout
            }
            manifest.put("publisherSilentWhileRetryHeld", true)

            // The child reads the public durable snapshot on its control worker before unholding next().
            targetControl.command("DRAIN_AND_RELEASE", JsonObject().put("packetId", packetId))
            val committed = targetControl.await("ACK_COMMITTED")
            assertEquals(0, committed.getInteger("outboundCount"))
            targetControl.await("SECOND_RELEASED")
            val secondReply = targetControl.await("SECOND_SUCCESS")
            assertEquals(retry.getString("replyAddress"), secondReply.getString("replyAddress"))
            val requestOne = sourceControl.await("SOURCE_REQUEST_1")
            val requestTwo = sourceControl.await("SOURCE_REQUEST_2")
            assertEquals(firstRequest.getString("replyAddress"), requestOne.getString("replyAddress"))
            assertEquals(retry.getString("replyAddress"), requestTwo.getString("replyAddress"))
            assertEquals(envelope, requestOne.getJsonObject("envelope"))
            assertEquals(envelope, requestTwo.getJsonObject("envelope"))
            val receivedReply = sourceControl.await("RETRY_REPLY_DELIVERED")
            assertEquals(retry.getString("replyAddress"), receivedReply.getString("replyAddress"))
            assertEquals(secondReply.getJsonObject("response"), receivedReply.getJsonObject("response"))
            assertEquals(true, receivedReply.getJsonObject("response").getBoolean("success"))
            assertTrue(receivedReply.getLong("elapsedBeforeNextNanos") in 0 until TimeUnit.MILLISECONDS.toNanos(1500))
            assertTrue(receivedReply.getLong("elapsedAfterNextNanos") in 0 until TimeUnit.MILLISECONDS.toNanos(1500))
            manifest.put("retryReplyDelivered", receivedReply.copy())

            val puback = readPacket(publisher, publisherId, tcp)
            assertEquals(0x40, puback.first)
            assertEquals(listOf(0, 37), puback.second.map { it.toInt() and 0xff })

            verifyNoNewExchange(subscriber, subscriberId, packetId, topic, payload, tcp, sourceControl, targetControl)
            manifest.put("verified", true)
        } catch (problem: Throwable) {
            primaryFailure = problem
            manifest.put("verified", false).put("failure", "${problem.javaClass.name}: ${problem.message}")
            throw problem
        } finally {
            val interrupted = Thread.interrupted()
            val cleanup = mutableListOf<Throwable>()
            fun finish(action: () -> Unit) { runCatching(action).onFailure { cleanup.add(it) } }
            controls.asReversed().forEach { control -> finish { control.close() } }
            sockets.asReversed().forEach { socket -> finish { socket.close() } }
            reservations.asReversed().forEach { socket -> finish { socket.close() } }
            processes.asReversed().forEach { process ->
                finish { terminate(process) }
                if (primaryFailure == null) finish {
                    check(!process.terminationRequested && !process.forceRequested && process.process.exitValue() == 0) {
                        "Broker ${process.node.id} did not complete normal shutdown after control EOF"
                    }
                }
                finish {
                    manifest.getJsonArray("processes").add(JsonObject().put("nodeId", process.node.id)
                        .put("pid", process.process.pid()).put("args", JsonArray(process.args))
                        .put("ports", JsonArray(process.node.ports)).put("alive", process.process.isAlive)
                        .put("exitCode", if (process.process.isAlive) null else process.process.exitValue())
                        .put("terminationRequested", process.terminationRequested)
                        .put("forceRequested", process.forceRequested))
                }
            }
            // Capture logs only after all owned processes have stopped, including their shutdown diagnostics.
            if (processes.none { it.process.isAlive }) {
                processes.forEach { process -> finish {
                    Files.copy(process.node.directory.resolve("broker.log"), artifacts.resolve("${process.node.id}.log"),
                        StandardCopyOption.REPLACE_EXISTING)
                } }
                if (manifest.getBoolean("verified") == true) finish {
                    val source = processes.first().node
                    val targetId = processes.last().node.id
                    val sourceLog = Files.readString(artifacts.resolve("${source.id}.log"))
                    val address = "remote.distribute.message.$targetId"
                    listOf("EventBus error sending to $address (attempt 2/2)",
                        "EventBus request to $address failed (attempt 2/2)",
                        "Message delivery to $targetId failed:", "Failed to deliver message to node $targetId:",
                        "Failed to distribute message: 37 to remote nodes").forEach { marker ->
                        check(!sourceLog.contains(marker)) { "Source production log reports retry failure: $marker" }
                    }
                    manifest.put("finalSourceFailureMarkersAbsent", true)
                }
                finish {
                    check(privateDirectory.toRealPath().parent == artifacts.toRealPath())
                    Files.walk(privateDirectory).use { files -> files.sorted(Comparator.reverseOrder()).forEach { Files.delete(it) } }
                }
            }
            finish { http.shutdownNow(); check(http.awaitTermination(Duration.ofSeconds(5))) }
            finish { Files.writeString(artifacts.resolve("tcp.json"), JsonObject().put("events", tcp).encodePrettily()) }
            if (cleanup.isNotEmpty()) manifest.put("verified", false).put("cleanupFailures",
                JsonArray(cleanup.map { "${it.javaClass.name}: ${it.message}" }))
            finish { Files.writeString(artifacts.resolve("processes.json"), manifest.encodePrettily()) }
            if (interrupted) Thread.currentThread().interrupt()
            if (cleanup.isNotEmpty()) {
                val problem = IllegalStateException("Reply-loss fixture cleanup failed", cleanup.first())
                cleanup.drop(1).forEach(problem::addSuppressed)
                primaryFailure?.addSuppressed(problem) ?: throw problem
            }
        }
    }

    @Test
    // Will outbox 的首个成功回复丢失后，第二次 transport request 必须复用同一 durable claim。
    fun `durable Will reply loss retries the same claim after target PUBACK commits`() {
        val repository = Path.of("").toAbsolutePath().normalize()
        val nonce = UUID.randomUUID().toString()
        val publisherId = "will-source-$nonce"
        val subscriberId = "will-target-$nonce"
        val topic = "will/reply-loss/$nonce/" + "x".repeat(96)
        val payload = "will-$nonce-" + "p".repeat(80)
        val artifacts = Files.createDirectories(repository.resolve(".scratch/cluster-reply-loss-will").resolve(nonce))
        val privateDirectory = Files.createDirectory(artifacts.resolve("private"))
        val processes = mutableListOf<BrokerProcess>()
        val sockets = mutableListOf<Socket>()
        val reservations = mutableListOf<ServerSocket>()
        val controls = mutableListOf<Control>()
        val tcp = JsonArray()
        val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()
        val manifest = JsonObject().put("nonce", nonce).put("mode", "full-will").put("qos", 1)
            .put("topic", topic).put("publisherId", publisherId).put("subscriberId", subscriberId)
            .put("processes", JsonArray())
        var primaryFailure: Throwable? = null
        try {
            val jar = Files.list(repository.resolve("build/libs")).use { files ->
                files.filter { it.fileName.toString().endsWith("-all.jar") }.toList().single()
            }
            manifest.put("jar", jar.toString()).put("jarSHA256", sha256(jar))
            reservations.addAll(reservePorts(listOf(47500, 47501, 47100, 47101)))
            val ports = reservePorts(List(10) { 0 }).also { reservations.addAll(it) }.map { it.localPort }
            reservations.forEach { it.close() }
            reservations.clear()
            val source = Node("will-a-$nonce", ports.take(5), privateDirectory.resolve("source"))
            val target = Node("will-b-$nonce", ports.drop(5), privateDirectory.resolve("target"))
            val secret = UUID.randomUUID().toString() + UUID.randomUUID()
            listOf(source, target).forEach { configure(it, secret) }
            val sourceControl = Control(nonce, "source", source.id, publisherId, artifacts.resolve("source-control.json"))
                .also { controls.add(it) }
            val targetControl = Control(nonce, "target", target.id, subscriberId, artifacts.resolve("target-control.json"))
                .also { controls.add(it) }
            start(source, target.id, publisherId, publisherId, topic, payload, jar, sourceControl)
                .also { processes.add(it) }
            awaitReady(http, processes.single())
            sourceControl.await("READY")
            val credentials = JsonObject().put("username", "operator-$nonce").put("password", "reply-$nonce-Will!")
            val bootstrap = post(http, source.apiPort, "/api/bootstrap/admin", credentials)
            assertEquals(200, bootstrap.statusCode(), bootstrap.body())
            assertEquals(true, JsonObject(bootstrap.body()).getBoolean("success"))
            val login = post(http, source.apiPort, "/api/auth", credentials)
            assertEquals(200, login.statusCode(), login.body())
            val token = requireNotNull(JsonObject(login.body()).getString("token"))
            start(target, target.id, subscriberId, publisherId, topic, payload, jar, targetControl)
                .also { processes.add(it) }
            awaitReady(http, processes.last())
            targetControl.await("READY")
            listOf(source, target).forEach { node ->
                Files.writeString(artifacts.resolve("${node.id}-members.json"),
                    awaitMembers(http, node, token, setOf(source.id, target.id)).encodePrettily())
            }

            val subscriber = connect(target.mqttPort, subscriberId, sockets, tcp)
            val targetArmed = targetControl.await("ARMED")
            val publisher = connectWithWill(source.mqttPort, publisherId, topic, payload, sockets, tcp)
            val sourceArmed = sourceControl.await("ARMED")
            manifest.put("sourceOwner", sourceArmed.getJsonObject("owner"))
                .put("targetOwner", targetArmed.getJsonObject("owner"))
            assertEquals(source.id, sourceArmed.getString("nodeId"))
            assertEquals(target.id, targetArmed.getString("nodeId"))

            writePacket(subscriber, subscriberId, 0x82, Buffer.buffer().appendShort(1)
                .appendShort(topic.length.toShort()).appendString(topic).appendByte(1).bytes, tcp)
            val suback = readPacket(subscriber, subscriberId, tcp)
            assertEquals(0x90, suback.first)
            assertEquals(listOf(0, 1, 1), suback.second.map { it.toInt() and 0xff })

            sourceControl.command("CAPTURE_WILL")
            val bound = sourceControl.await("WILL_BOUND")
            val willId = requireNotNull(bound.getString("willId"))
            assertEquals(sourceArmed.getJsonObject("owner"), bound.getJsonObject("owner"))
            sourceControl.command("OBSERVE_WILL", JsonObject().put("stage", "PENDING").put("willId", willId))
            val pending = sourceControl.await("WILL_PENDING")
            assertEquals("PENDING", pending.getString("state"))
            assertEquals(null, pending.getString("terminationCause"))
            assertEquals("will:$willId", pending.getString("publicationId"))
            assertEquals(sourceArmed.getJsonObject("owner"), pending.getJsonObject("owner"))
            assertEquals(true, pending.getBoolean("specPresent"))
            assertEquals(topic, pending.getString("specTopic"))
            assertEquals(1, pending.getInteger("specQos"))
            assertEquals(Base64.getEncoder().encodeToString(payload.toByteArray(Charsets.UTF_8)),
                pending.getString("specPayloadBase64"))

            targetControl.command("ARM_READINESS_GATE")
            targetControl.await("READINESS_GATE_ARMED")
            targetControl.await("READINESS_GATE_REQUESTED")
            publisher.close()

            // Keep target maintenance suspended until the source sends the claimed Will.
            val requestOne = sourceControl.await("SOURCE_REQUEST_1")
            val firstRequest = targetControl.await("FIRST_REQUEST")
            assertEquals(firstRequest.getString("replyAddress"), requestOne.getString("replyAddress"))
            val firstEnvelope = firstRequest.getJsonObject("envelope")
            assertEquals(firstEnvelope, requestOne.getJsonObject("envelope"))
            val firstClaim = requireNotNull(firstEnvelope.getJsonObject("durablePublication"))
            assertEquals("will:$willId", firstClaim.getString("publicationId"))
            assertEquals(sourceArmed.getJsonObject("owner"), firstClaim.getJsonObject("sourceOwner"))
            assertEquals(1, firstClaim.getInteger("attempt"))
            assertTrue(firstClaim.getString("claimId").isNotEmpty())
            targetControl.command("RELEASE_READINESS")
            targetControl.await("READINESS_GATE_RELEASED")
            assertEquals(true, targetControl.await("CLAIM_GATE_OBSERVED").getBoolean("ready"))
            val droppedReply = targetControl.await("FIRST_REPLY_DROPPED")
            assertEquals(firstRequest.getString("replyAddress"), droppedReply.getString("replyAddress"))
            assertEquals(true, droppedReply.getJsonObject("response").getBoolean("success"))
            val firstDelivery = readPacket(subscriber, subscriberId, tcp)
            assertEquals(0x32, firstDelivery.first)
            val packetId = assertPublication(firstDelivery, topic, payload)
            targetControl.command("OBSERVE_FIRST", JsonObject().put("packetId", packetId))
            val accepted = targetControl.await("FIRST_ACCEPTED")
            assertEquals(listOf(packetId), accepted.getJsonArray("outboundPacketIds").map { (it as Number).toInt() })
            assertEquals("will:$willId", accepted.getString("publicationId"))
            assertEquals(subscriberId, accepted.getString("targetClientId"))
            assertEquals(targetArmed.getJsonObject("owner").getString("sessionId"), accepted.getString("targetSessionId"))
            writePacket(subscriber, subscriberId, 0x40, packetIdBytes(packetId), tcp)

            val retry = targetControl.await("SECOND_HELD")
            assertEquals(firstRequest.getJsonObject("envelope"), retry.getJsonObject("envelope"))
            assertTrue(firstRequest.getString("replyAddress") != retry.getString("replyAddress"))
            val envelope = requireNotNull(retry.getJsonObject("envelope"))
            assertEquals(source.id, envelope.getString("nodeId"))
            assertEquals(target.id, envelope.getString("targetNodeId"))
            assertEquals(publisherId, envelope.getString("clientId"))
            assertEquals(topic, envelope.getString("actualTopic"))
            assertTrue(envelope.getLong("sequence") > 0)
            assertTrue(envelope.getString("publicationId").startsWith("will:"))
            assertTrue(envelope.getJsonObject("durablePublication") != null)
            assertEquals(targetArmed.getJsonObject("owner"),
                envelope.getJsonObject("subscriberOwners").getJsonObject(subscriberId))

            sourceControl.command("OBSERVE_WILL", JsonObject().put("stage", "IN_FLIGHT").put("willId", willId))
            val inFlight = sourceControl.await("WILL_IN_FLIGHT")
            assertEquals("IN_FLIGHT", inFlight.getString("state"))
            assertEquals("will:$willId", inFlight.getString("publicationId"))
            assertEquals(sourceArmed.getJsonObject("owner"), inFlight.getJsonObject("owner"))
            assertTrue(inFlight.getString("claimId").isNotEmpty())
            assertTrue(inFlight.getLong("leaseUntilMillis") > System.currentTimeMillis())
            assertTrue(inFlight.getLong("firstPublishedAtMillis") > 0)
            assertEquals("CONNECTION_LOST", inFlight.getString("terminationCause"))
            val durable = requireNotNull(envelope.getJsonObject("durablePublication"))
            assertEquals(inFlight.getString("publicationId"), durable.getString("publicationId"))
            assertEquals(inFlight.getJsonObject("owner"), durable.getJsonObject("sourceOwner"))
            assertEquals(inFlight.getInteger("attempt"), durable.getInteger("attempt"))
            assertEquals(inFlight.getString("claimId"), durable.getString("claimId"))
            assertEquals(inFlight.getLong("leaseUntilMillis"), durable.getLong("leaseUntilMillis"))
            assertEquals(inFlight.getLong("firstPublishedAtMillis"), durable.getLong("firstPublishedAtMillis"))

            targetControl.command("DRAIN_AND_RELEASE", JsonObject().put("packetId", packetId))
            val committed = targetControl.await("ACK_COMMITTED")
            assertEquals(0, committed.getInteger("outboundCount"))
            targetControl.await("SECOND_RELEASED")
            val secondReply = targetControl.await("SECOND_SUCCESS")
            assertEquals(retry.getString("replyAddress"), secondReply.getString("replyAddress"))
            val requestTwo = sourceControl.await("SOURCE_REQUEST_2")
            assertEquals(retry.getString("replyAddress"), requestTwo.getString("replyAddress"))
            assertEquals(envelope, requestTwo.getJsonObject("envelope"))
            val receivedReply = sourceControl.await("RETRY_REPLY_DELIVERED")
            assertEquals(retry.getString("replyAddress"), receivedReply.getString("replyAddress"))
            assertEquals(secondReply.getJsonObject("response"), receivedReply.getJsonObject("response"))
            assertEquals(true, receivedReply.getJsonObject("response").getBoolean("success"))
            sourceControl.command("OBSERVE_WILL", JsonObject().put("stage", "COMPLETED").put("willId", willId))
            val completed = sourceControl.await("WILL_COMPLETED")
            assertEquals("COMPLETED", completed.getString("state"))
            assertEquals("will:$willId", completed.getString("publicationId"))
            assertEquals(sourceArmed.getJsonObject("owner"), completed.getJsonObject("owner"))
            assertEquals(inFlight.getInteger("attempt"), completed.getInteger("attempt"))
            assertEquals(inFlight.getLong("firstPublishedAtMillis"), completed.getLong("firstPublishedAtMillis"))
            assertEquals(null, completed.getString("claimId"))
            assertEquals(null, completed.getString("leaseUntilMillis"))
            assertEquals(null, completed.getString("nextAttemptAtMillis"))
            assertEquals(null, completed.getString("lastFailureAtMillis"))
            assertEquals(false, completed.getBoolean("specPresent"))
            assertTrue(completed.getLong("completedAtMillis") > 0)
            verifyNoNewExchange(subscriber, subscriberId, packetId, topic, payload, tcp, sourceControl, targetControl)
            manifest.put("verified", true).put("willId", willId).put("retryReplyDelivered", receivedReply.copy())
        } catch (problem: Throwable) {
            primaryFailure = problem
            manifest.put("verified", false).put("failure", "${problem.javaClass.name}: ${problem.message}")
            throw problem
        } finally {
            val interrupted = Thread.interrupted()
            val cleanup = mutableListOf<Throwable>()
            fun finish(action: () -> Unit) { runCatching(action).onFailure { cleanup.add(it) } }
            controls.asReversed().forEach { control -> finish { control.close() } }
            sockets.asReversed().forEach { socket -> finish { socket.close() } }
            reservations.asReversed().forEach { socket -> finish { socket.close() } }
            processes.asReversed().forEach { process ->
                finish { terminate(process) }
                if (primaryFailure == null) finish {
                    check(!process.terminationRequested && !process.forceRequested && process.process.exitValue() == 0) {
                        "Broker ${process.node.id} did not complete normal shutdown after control EOF"
                    }
                }
                finish {
                    manifest.getJsonArray("processes").add(JsonObject().put("nodeId", process.node.id)
                        .put("pid", process.process.pid()).put("args", JsonArray(process.args))
                        .put("ports", JsonArray(process.node.ports)).put("alive", process.process.isAlive)
                        .put("exitCode", if (process.process.isAlive) null else process.process.exitValue())
                        .put("terminationRequested", process.terminationRequested)
                        .put("forceRequested", process.forceRequested))
                }
            }
            if (processes.none { it.process.isAlive }) {
                processes.forEach { process -> finish {
                    Files.copy(process.node.directory.resolve("broker.log"), artifacts.resolve("${process.node.id}.log"),
                        StandardCopyOption.REPLACE_EXISTING)
                } }
                finish {
                    check(privateDirectory.toRealPath().parent == artifacts.toRealPath())
                    Files.walk(privateDirectory).use { files -> files.sorted(Comparator.reverseOrder()).forEach { Files.delete(it) } }
                }
            }
            finish { http.shutdownNow(); check(http.awaitTermination(Duration.ofSeconds(5))) }
            finish { Files.writeString(artifacts.resolve("tcp.json"), JsonObject().put("events", tcp).encodePrettily()) }
            if (cleanup.isNotEmpty()) manifest.put("verified", false).put("cleanupFailures",
                JsonArray(cleanup.map { "${it.javaClass.name}: ${it.message}" }))
            finish { Files.writeString(artifacts.resolve("processes.json"), manifest.encodePrettily()) }
            if (interrupted) Thread.currentThread().interrupt()
            if (cleanup.isNotEmpty()) {
                val problem = IllegalStateException("Will reply-loss fixture cleanup failed", cleanup.first())
                cleanup.drop(1).forEach(problem::addSuppressed)
                primaryFailure?.addSuppressed(problem) ?: throw problem
            }
        }
    }

    @Test
    // 两个分片 owner 选择同一目标节点时，持久发布为节点上的所有匹配订阅者各投递一次。
    fun `durable QoS2 sharding reaches both subscribers on one broker through separate shard owners`() {
        val repository = Path.of("").toAbsolutePath().normalize()
        val nonce = UUID.randomUUID().toString()
        val artifacts = Files.createDirectories(repository.resolve(".scratch/cluster-durable-sharding").resolve(nonce))
        val privateDirectory = Files.createDirectory(artifacts.resolve("private"))
        val jar = Files.list(repository.resolve("build/libs")).use { files ->
            files.filter { it.fileName.toString().endsWith("-all.jar") }.toList().single()
        }
        val manifest = JsonObject().put("nonce", nonce).put("mode", "sharding")
            .put("jar", jar.toString()).put("jarSHA256", sha256(jar)).put("processes", JsonArray())
        val tcp = JsonArray()
        val processes = mutableListOf<BrokerProcess>()
        val sockets = mutableListOf<Socket>()
        val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()
        var targetControl: Control? = null
        var primaryFailure: Throwable? = null
        try {
            val discoveryPorts = reservePorts(listOf(47500, 47501, 47100, 47101))
            val ports = try {
                reservePorts(List(10) { 0 }).let { reservations ->
                    try { reservations.map { it.localPort } } finally { reservations.forEach { it.close() } }
                }
            } finally {
                discoveryPorts.forEach { it.close() }
            }
            val source = Node("shard-a-$nonce", ports.take(5), privateDirectory.resolve("source"))
            val target = Node("shard-b-$nonce", ports.drop(5), privateDirectory.resolve("target"))
            val publisherId = "shard-source-$nonce"
            val exactId = "shard-exact-$nonce"
            val wildcardId = "shard-wildcard-$nonce"
            val localPublisherId = "shard-local-source-$nonce"
            val secret = UUID.randomUUID().toString() + UUID.randomUUID()
            val members = setOf(source.id, target.id)
            val hasher = ConsistentHasher(150).apply { addNodes(members) }
            val shardKeys = ShardingKeyGenerator()
            val topic = (0..1023).asSequence().map { "shard-$nonce-$it/value" }.first { candidate ->
                hasher.getNode(shardKeys.generateShardKey(candidate)) == source.id &&
                    hasher.getNode(shardKeys.generateShardKey("${candidate.substringBefore('/')}/#")) == target.id
            }
            val wildcard = "${topic.substringBefore('/')}/#"
            manifest.put("topic", topic).put("shardOwners", JsonObject().put(topic, source.id).put(wildcard, target.id))
            listOf(source, target).forEach { configure(it, secret, clusterMode = "sharding") }
            val sourceProcess = start(source, jar, ClusterShardingTestBroker::class.java).also { processes.add(it) }
            awaitReady(http, sourceProcess)
            val credentials = JsonObject().put("username", "operator-$nonce").put("password", "shard-$nonce-A9!")
            val bootstrap = post(http, source.apiPort, "/api/bootstrap/admin", credentials)
            assertEquals(200, bootstrap.statusCode(), bootstrap.body())
            val login = post(http, source.apiPort, "/api/auth", credentials)
            assertEquals(200, login.statusCode(), login.body())
            val token = requireNotNull(JsonObject(login.body()).getString("token"))
            val control = Control(nonce, "target", target.id, exactId, artifacts.resolve("target-control.json"))
                .also { targetControl = it }
            val targetProcess = start(target, target.id, exactId, publisherId, topic, "readiness-only-$nonce",
                jar, control, ClusterShardingTestBroker::class.java).also { processes.add(it) }
            awaitReady(http, targetProcess)
            control.await("READY")
            listOf(source, target).forEach { node ->
                Files.writeString(artifacts.resolve("${node.id}-members.json"),
                    awaitMembers(http, node, token, members).encodePrettily())
            }
            awaitBrokerLog(sourceProcess, "Successfully handled node join: ${target.id}")
            val exact = connect(target.mqttPort, exactId, sockets, tcp)
            manifest.put("targetOwner", control.await("ARMED").getJsonObject("owner"))
            val wildcardSubscriber = connect(target.mqttPort, wildcardId, sockets, tcp)
            subscribe(exact, exactId, topic, tcp)
            subscribe(wildcardSubscriber, wildcardId, wildcard, tcp)
            awaitBrokerLog(targetProcess, "Client: $exactId - Subscribe message: 1 sent to sharding node ${source.id} successfully")
            awaitBrokerLog(targetProcess, "Client: $wildcardId - Subscribe message: 1 sent to sharding node ${target.id} successfully")

            val publisher = connect(source.mqttPort, publisherId, sockets, tcp)
            val durablePayload = "durable-$nonce"
            writePacket(publisher, publisherId, 0x34,
                mqttUtf8(topic) + packetIdBytes(37) + durablePayload.toByteArray(Charsets.UTF_8), tcp)
            assertPacket(publisher, publisherId, 0x50, 37, tcp)
            // Gate the target's claim scan before PUBREL creates dispatchable work.
            control.command("ARM_READINESS_GATE")
            control.await("READINESS_GATE_ARMED")
            control.await("READINESS_GATE_REQUESTED")
            writePacket(publisher, publisherId, 0x62, packetIdBytes(37), tcp)
            assertPacket(publisher, publisherId, 0x70, 37, tcp)
            val subscribers = listOf(exactId to exact, wildcardId to wildcardSubscriber)
            subscribers.forEach { (clientId, socket) -> acceptQos1(socket, clientId, topic, durablePayload, tcp) }
            processes.forEach { process ->
                awaitBrokerLog(process, "Client: $publisherId - Distributing message", "topic: $topic) to nodes: ([${target.id}])")
            }
            control.command("RELEASE_READINESS")
            control.await("READINESS_GATE_RELEASED")
            assertEquals(true, control.await("CLAIM_GATE_OBSERVED").getBoolean("ready"))
            subscribers.forEach { (clientId, socket) -> assertMqttQuiet(socket, clientId) }

            // 同节点的普通 QoS 1 继续由分片路由投递。
            val localPublisher = connect(target.mqttPort, localPublisherId, sockets, tcp)
            val ordinaryPayload = "ordinary-$nonce"
            writePacket(localPublisher, localPublisherId, 0x32,
                mqttUtf8(topic) + packetIdBytes(38) + ordinaryPayload.toByteArray(), tcp)
            assertPacket(localPublisher, localPublisherId, 0x40, 38, tcp)
            subscribers.forEach { (clientId, socket) -> acceptQos1(socket, clientId, topic, ordinaryPayload, tcp) }
            subscribers.forEach { (clientId, socket) -> assertMqttQuiet(socket, clientId) }
            manifest.put("verified", true)
        } catch (problem: Throwable) {
            primaryFailure = problem
            manifest.put("verified", false).put("failure", "${problem.javaClass.name}: ${problem.message}")
            throw problem
        } finally {
            val interrupted = Thread.interrupted()
            val cleanup = mutableListOf<Throwable>()
            fun finish(action: () -> Unit) { runCatching(action).onFailure { cleanup.add(it) } }
            targetControl?.let { control -> finish { control.close() } }
            sockets.asReversed().forEach { socket -> finish { socket.close() } }
            processes.asReversed().forEach { process ->
                finish { process.process.outputStream.close() }
                finish { terminate(process) }
                finish {
                    val alive = process.process.isAlive
                    val exitCode = if (alive) null else process.process.exitValue()
                    manifest.getJsonArray("processes").add(JsonObject().put("nodeId", process.node.id)
                        .put("pid", process.process.pid()).put("args", JsonArray(process.args))
                        .put("ports", JsonArray(process.node.ports)).put("alive", alive).put("exitCode", exitCode)
                        .put("terminationRequested", process.terminationRequested).put("forceRequested", process.forceRequested))
                    if (primaryFailure == null) check(exitCode == 0 && !process.terminationRequested && !process.forceRequested) {
                        "Broker ${process.node.id} did not complete normal shutdown after stdin EOF"
                    }
                }
                if (!process.process.isAlive) finish {
                    Files.copy(process.node.directory.resolve("broker.log"), artifacts.resolve("${process.node.id}.log"))
                }
            }
            if (processes.none { it.process.isAlive }) finish {
                check(privateDirectory.toRealPath().parent == artifacts.toRealPath())
                Files.walk(privateDirectory).use { files -> files.sorted(Comparator.reverseOrder()).forEach { Files.delete(it) } }
            }
            finish { http.shutdownNow(); check(http.awaitTermination(Duration.ofSeconds(5))) }
            finish { Files.writeString(artifacts.resolve("tcp.json"), JsonObject().put("events", tcp).encodePrettily()) }
            if (cleanup.isNotEmpty()) manifest.put("verified", false).put("cleanupFailures",
                JsonArray(cleanup.map { "${it.javaClass.name}: ${it.message}" }))
            finish { Files.writeString(artifacts.resolve("processes.json"), manifest.encodePrettily()) }
            if (interrupted) Thread.currentThread().interrupt()
            if (cleanup.isNotEmpty()) {
                val problem = IllegalStateException("Sharding fixture cleanup failed", cleanup.first())
                cleanup.drop(1).forEach(problem::addSuppressed)
                primaryFailure?.addSuppressed(problem) ?: throw problem
            }
        }
    }

    enum class ShardOwnerExit { STAYS, SHUTDOWN, CRASH, EVENT_BUS_DISCONNECT }

    @ParameterizedTest(name = "shard owner exit: {0}")
    @EnumSource(ShardOwnerExit::class)
    fun `sharding restores pending QoS 1 deliveries`(ownerExit: ShardOwnerExit) {
        val repository = Path.of("").toAbsolutePath().normalize()
        val nonce = UUID.randomUUID().toString()
        val artifacts = Files.createDirectories(repository.resolve(".scratch/cluster-offline-qos1").resolve(nonce))
        val privateDirectory = Files.createDirectory(artifacts.resolve("private"))
        val jar = Files.list(repository.resolve("build/libs")).use { files ->
            files.filter { it.fileName.toString().endsWith("-all.jar") }.toList().single()
        }
        val manifest = JsonObject().put("nonce", nonce).put("mode", "sharding").put("ownerExit", ownerExit.name)
            .put("jar", jar.toString()).put("jarSHA256", sha256(jar)).put("processes", JsonArray())
        val tcp = JsonArray()
        val processes = mutableListOf<BrokerProcess>()
        val sockets = mutableListOf<Socket>()
        val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()
        var primaryFailure: Throwable? = null
        var crashedBroker: BrokerProcess? = null
        var eventBusLink: EventBusTestLink? = null
        try {
            val discoveryPorts = reservePorts(listOf(47500, 47501, 47100, 47101))
            val ports = try {
                val reservations = reservePorts(List(if (ownerExit == ShardOwnerExit.CRASH) 16 else 11) { 0 })
                try { reservations.map { it.localPort } } finally { reservations.forEach { it.close() } }
            } finally {
                discoveryPorts.forEach { it.close() }
            }
            val source = Node("offline-a-$nonce", ports.take(5), privateDirectory.resolve("source"))
            val target = Node("offline-b-$nonce", ports.subList(5, 10), privateDirectory.resolve("target"))
            val metricsPort = ports.last()
            val publisherId = "offline-publisher-$nonce"
            val subscriberId = "offline-subscriber-$nonce"
            val secret = UUID.randomUUID().toString() + UUID.randomUUID()
            val members = setOf(source.id, target.id)
            val hasher = ConsistentHasher(150).apply { addNodes(members) }
            val shardKeys = ShardingKeyGenerator()
            val topic = (0..1023).asSequence().map { "offline-$nonce-$it/value" }.first { candidate ->
                hasher.getNode(shardKeys.generateShardKey(candidate)) == target.id &&
                    hasher.getNode(shardKeys.generateShardKey("${candidate.substringBefore('/')}/#")) == source.id
            }
            val wildcard = "${topic.substringBefore('/')}/#"
            manifest.put("topic", topic).put("shardOwners", JsonObject().put(topic, target.id).put(wildcard, source.id))
            val outboundLimit = 4_096L
            configure(source, secret, clusterMode = "sharding", maxOutboundBytes = outboundLimit,
                metricsPort = metricsPort)
            if (ownerExit == ShardOwnerExit.EVENT_BUS_DISCONNECT) {
                eventBusLink = EventBusTestLink(target.eventBusPort)
                manifest.put("eventBusPublicPort", eventBusLink.port)
            }
            configure(target, secret, clusterMode = "sharding", maxOutboundBytes = outboundLimit,
                eventBusPublicPort = eventBusLink?.port ?: target.eventBusPort,
                advertisedHost = if (ownerExit == ShardOwnerExit.STAYS) "localhost" else null)

            val sourceProcess = start(source, jar, ClusterShardingTestBroker::class.java).also { processes.add(it) }
            awaitReady(http, sourceProcess)
            val credentials = JsonObject().put("username", "operator-$nonce").put("password", "offline-$nonce-A9!")
            val bootstrap = post(http, source.apiPort, "/api/bootstrap/admin", credentials)
            assertEquals(200, bootstrap.statusCode(), bootstrap.body())
            val login = post(http, source.apiPort, "/api/auth", credentials)
            assertEquals(200, login.statusCode(), login.body())
            val token = requireNotNull(JsonObject(login.body()).getString("token"))

            val targetProcess = start(target, jar, ClusterShardingTestBroker::class.java).also { processes.add(it) }
            awaitReady(http, targetProcess)
            listOf(source, target).forEach { node ->
                val listing = awaitMembers(http, node, token, members)
                Files.writeString(artifacts.resolve("${node.id}-members.json"),
                    listing.encodePrettily())
                if (ownerExit == ShardOwnerExit.STAYS) {
                    assertAdvertisedEndpoints(http, listing, mapOf(source to "127.0.0.1", target to "localhost"),
                        node, token, sockets, tcp)
                }
            }
            awaitBrokerLog(sourceProcess, "Successfully handled node join: ${target.id}")

            fun failureCounts(stage: String): DistributionFailures =
                readDistributionFailures(http, metricsPort).also {
                    manifest.put(stage, JsonObject().put("timeout", it.timeout).put("rejected", it.rejected)
                        .put("error", it.error))
                }

            val baselineFailures = failureCounts("initialDistributionFailures")
            val subscriber = connect(target.mqttPort, subscriberId, sockets, tcp)
            subscribe(subscriber, subscriberId, topic, tcp)
            subscribe(subscriber, subscriberId, wildcard, tcp, qos = 0)
            val publisher = connect(source.mqttPort, publisherId, sockets, tcp)
            fun publish(packetId: Int, payload: String) {
                writePacket(publisher, publisherId, 0x32,
                    mqttUtf8(topic) + packetIdBytes(packetId) + payload.toByteArray(Charsets.UTF_8), tcp)
                assertPacket(publisher, publisherId, 0x40, packetId, tcp)
            }
            fun awaitShardRecovery() {
                awaitBrokerLog(sourceProcess, "Successfully handled node leave: ${target.id}",
                    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60))
                Files.writeString(artifacts.resolve("surviving-members.json"),
                    awaitMembers(http, source, token, setOf(source.id)).encodePrettily())
            }
            val before = "online-before-$nonce"
            publish(21, before)
            if (ownerExit == ShardOwnerExit.CRASH) {
                val first = readPacket(subscriber, subscriberId, tcp)
                assertEquals(0x32, first.first)
                val packetId = assertPublication(first, topic, before)
                // Keep the subscriber connected and its PUBACK outstanding across the crash.
                crashedBroker = targetProcess
                targetProcess.process.destroyForcibly()
                assertTrue(targetProcess.process.waitFor(30, TimeUnit.SECONDS), "The crashed broker must exit")
                assertNotEquals(0, targetProcess.process.exitValue())
                awaitShardRecovery()

                val resumed = connect(source.mqttPort, subscriberId, sockets, tcp, sessionPresent = true)
                val replay = readPacket(resumed, subscriberId, tcp)
                assertEquals(0x3a, replay.first, "The saved PUBLISH must be retransmitted with DUP set")
                assertEquals(packetId, assertPublication(replay, topic, before))
                writePacket(resumed, subscriberId, 0x40, packetIdBytes(packetId), tcp)
                assertMqttQuiet(resumed, subscriberId)

                val after = "online-after-crash-$nonce"
                publish(22, after)
                acceptQos1(resumed, subscriberId, topic, after, tcp)
                assertMqttQuiet(resumed, subscriberId)

                val replacement = target.copy(ports = ports.subList(10, 15), directory = privateDirectory.resolve("target-rejoin"))
                configure(replacement, secret, clusterMode = "sharding", maxOutboundBytes = outboundLimit)
                val sourceLogLines = Files.readAllLines(source.directory.resolve("broker.log")).size
                val replacementProcess = start(replacement, jar, ClusterShardingTestBroker::class.java)
                    .also { processes.add(it) }
                awaitReady(http, replacementProcess)
                listOf(source, replacement).forEach { node ->
                    val listing = awaitMembers(http, node, token, members)
                    Files.writeString(artifacts.resolve("${node.id}-rejoined-members.json"),
                        listing.encodePrettily())
                    val entry = listing.getJsonArray("nodes").map { it as JsonObject }
                        .single { it.getString("id") == replacement.id }
                    assertEquals(replacement.mqttPort, entry.getInteger("mqttTcpPort"))
                    assertEquals(replacement.websocketPort, entry.getInteger("mqttWsPort"))
                    assertEquals(replacement.apiPort, entry.getInteger("apiPort"))
                }
                awaitBrokerLog(sourceProcess, "Successfully handled node join: ${target.id}",
                    fromLine = sourceLogLines)
                val oldBoot = brokerBootId(targetProcess)
                val newBoot = brokerBootId(replacementProcess)
                assertNotEquals(oldBoot, newBoot, "The returning broker must have a new Ignite boot ID")
                manifest.put("departedBootId", oldBoot.toString()).put("rejoinedBootId", newBoot.toString())

                writePacket(resumed, subscriberId, 0xe0, byteArrayOf(), tcp)
                assertEquals(-1, resumed.getInputStream().read(), "The survivor's subscriber connection must close")
                resumed.close()
                awaitBrokerLog(sourceProcess, "Client: $subscriberId - Disconnected (reason:")
                val rejoined = connect(replacement.mqttPort, subscriberId, sockets, tcp, sessionPresent = true)
                val afterRejoin = "online-after-rejoin-$nonce"
                publish(23, afterRejoin)
                acceptQos1(rejoined, subscriberId, topic, afterRejoin, tcp)
                assertMqttQuiet(rejoined, subscriberId)
                manifest.put("verified", true)
                return
            }
            acceptQos1(subscriber, subscriberId, topic, before, tcp)
            assertMqttQuiet(subscriber, subscriberId)
            val afterSuccess = failureCounts("distributionFailuresAfterSuccess")
            assertEquals(baselineFailures, afterSuccess, "Successful publication must leave failure counters unchanged")

            eventBusLink?.let { link ->
                val interrupted = link.disconnect()
                assertTrue(interrupted > 0, "The fault must interrupt an existing EventBus connection")
                val body = mqttUtf8(topic) + packetIdBytes(22) + "link-retry-$nonce".toByteArray(Charsets.UTF_8)
                publisher.soTimeout = 15_000
                writePacket(publisher, publisherId, 0x32, body, tcp)
                assertEquals(-1, publisher.getInputStream().read(),
                    "A publication that could not reach the shard owner must close without PUBACK")
                val refused = link.refusedConnections
                awaitBrokerLog(sourceProcess, "Client: $publisherId - Disconnected (reason:")
                assertMqttQuiet(subscriber, subscriberId)
                for (process in processes) {
                    assertTrue(process.process.isAlive)
                    val node = process.node
                    val health = get(http, node.healthPort, "/ready")
                    assertEquals(200, health.statusCode(), health.body())
                    Files.writeString(artifacts.resolve("${node.id}-disconnected-members.json"),
                        awaitMembers(http, node, token, members).encodePrettily())
                }
                manifest.put("interruptedEventBusConnections", interrupted)
                    .put("refusedEventBusConnections", refused)
                    .put("publisherClosedWithoutPubAck", true)
                val afterTimeout = failureCounts("distributionFailuresAfterTimeout")
                assertEquals(afterSuccess.copy(timeout = afterSuccess.timeout + 1), afterTimeout,
                    "One publication timeout must increment only the timeout counter")

                link.reconnect()
                val retried = connect(source.mqttPort, publisherId, sockets, tcp, sessionPresent = true)
                writePacket(retried, publisherId, 0x3a, body, tcp)
                assertPacket(retried, publisherId, 0x40, 22, tcp)
                acceptQos1(subscriber, subscriberId, topic, "link-retry-$nonce", tcp)
                assertMqttQuiet(subscriber, subscriberId)
                assertEquals(afterTimeout, failureCounts("distributionFailuresAfterRetry"),
                    "Successful retry must leave failure counters unchanged")
                manifest.put("verified", true)
                return
            }

            writePacket(subscriber, subscriberId, 0xe0, byteArrayOf(), tcp)
            assertEquals(-1, subscriber.getInputStream().read(), "The first connection must close")
            subscriber.close()
            // The transport logs this event after completeDisconnection commits the session state.
            awaitBrokerLog(targetProcess, "Client: $subscriberId - Disconnected (reason:")
            val offline = get(http, source.apiPort, "/api/user/$subscriberId/status", token)
            assertEquals(200, offline.statusCode(), offline.body())
            val status = JsonObject(offline.body())
            assertEquals(subscriberId, status.getString("clientId"))
            assertEquals(false, status.getBoolean("online"))
            Files.writeString(artifacts.resolve("offline-status.json"), status.encodePrettily())

            val first = "offline-first-$nonce"
            val second = "offline-second-$nonce"
            publish(22, first)
            if (ownerExit == ShardOwnerExit.SHUTDOWN) {
                targetProcess.process.outputStream.close()
                assertTrue(targetProcess.process.waitFor(30, TimeUnit.SECONDS), "The shard owner must shut down")
                assertEquals(0, targetProcess.process.exitValue())
                awaitShardRecovery()
            }
            publish(23, second)
            val resumed = connect(source.mqttPort, subscriberId, sockets, tcp, sessionPresent = true)
            acceptQos1(resumed, subscriberId, topic, first, tcp)
            acceptQos1(resumed, subscriberId, topic, second, tcp)
            assertMqttQuiet(resumed, subscriberId)
            val after = "online-after-$nonce"
            publish(24, after)
            acceptQos1(resumed, subscriberId, topic, after, tcp)
            assertMqttQuiet(resumed, subscriberId)

            writePacket(resumed, subscriberId, 0xe0, byteArrayOf(), tcp)
            assertEquals(-1, resumed.getInputStream().read(), "The resumed connection must close")
            resumed.close()
            awaitBrokerLog(sourceProcess, "Client: $subscriberId - Disconnected (reason:")
            val beforeRejection = failureCounts("distributionFailuresBeforeRejection")
            writePacket(publisher, publisherId, 0x32,
                mqttUtf8(topic) + packetIdBytes(25) + ByteArray(outboundLimit.toInt()) { 65 }, tcp)
            assertEquals(-1, publisher.getInputStream().read(),
                "MQTT 3.1.1 must close without PUBACK when the offline queue refuses the message")
            val recoveryPort = if (ownerExit == ShardOwnerExit.SHUTDOWN) source.mqttPort else target.mqttPort
            val afterRefusal = connect(recoveryPort, subscriberId, sockets, tcp, sessionPresent = true)
            assertMqttQuiet(afterRefusal, subscriberId)
            assertEquals(beforeRejection.copy(rejected = beforeRejection.rejected + 1),
                failureCounts("distributionFailuresAfterRejection"),
                "One capacity rejection must increment only the rejected counter")
            manifest.put("verified", true)
        } catch (problem: Throwable) {
            primaryFailure = problem
            manifest.put("verified", false).put("failure", "${problem.javaClass.name}: ${problem.message}")
            throw problem
        } finally {
            val cleanup = mutableListOf<Throwable>()
            fun finish(action: () -> Unit) { runCatching(action).onFailure { cleanup.add(it) } }
            sockets.asReversed().forEach { socket -> finish { socket.close() } }
            processes.asReversed().forEach { process ->
                finish { process.process.outputStream.close() }
                finish { terminate(process) }
                if (!process.process.isAlive) finish {
                    val exitCode = process.process.exitValue()
                    val logName = "${process.node.directory.fileName}.log"
                    manifest.getJsonArray("processes").add(JsonObject().put("nodeId", process.node.id)
                        .put("pid", process.process.pid()).put("args", JsonArray(process.args))
                        .put("ports", JsonArray(process.node.ports)).put("exitCode", exitCode)
                        .put("crashed", process === crashedBroker).put("log", logName))
                    Files.copy(process.node.directory.resolve("broker.log"), artifacts.resolve(logName))
                    if (primaryFailure == null && process !== crashedBroker) {
                        assertEquals(0, exitCode, "Broker did not shut down normally")
                    }
                }
            }
            eventBusLink?.let { link -> finish { link.close() } }
            if (processes.none { it.process.isAlive }) finish {
                check(privateDirectory.toRealPath().parent == artifacts.toRealPath())
                Files.walk(privateDirectory).use { files -> files.sorted(Comparator.reverseOrder()).forEach { Files.delete(it) } }
            }
            finish { http.shutdownNow(); check(http.awaitTermination(Duration.ofSeconds(5))) }
            finish { Files.writeString(artifacts.resolve("tcp.json"), JsonObject().put("events", tcp).encodePrettily()) }
            if (cleanup.isNotEmpty()) manifest.put("verified", false).put("cleanupFailures",
                JsonArray(cleanup.map { "${it.javaClass.name}: ${it.message}" }))
            finish { Files.writeString(artifacts.resolve("processes.json"), manifest.encodePrettily()) }
            if (cleanup.isNotEmpty()) {
                val problem = IllegalStateException("Offline QoS 1 fixture cleanup failed", cleanup.first())
                cleanup.drop(1).forEach(problem::addSuppressed)
                primaryFailure?.addSuppressed(problem) ?: throw problem
            }
        }
    }

    private fun awaitBrokerLog(broker: BrokerProcess, vararg expected: String,
        deadline: Long = System.nanoTime() + TimeUnit.SECONDS.toNanos(10), fromLine: Int = 0) {
        val log = broker.node.directory.resolve("broker.log")
        while (System.nanoTime() < deadline) {
            check(broker.process.isAlive) { "Broker ${broker.node.id} exited while awaiting ${expected.toList()}" }
            val lines = String(Files.readAllBytes(log), Charsets.UTF_8).lineSequence()
            if (lines.drop(fromLine).any { line -> expected.all { marker -> marker in line } }) return
            Thread.sleep(100)
        }
        throw AssertionError("Broker ${broker.node.id} did not log ${expected.toList()}")
    }

    private fun brokerBootId(broker: BrokerProcess): UUID = Files.lines(broker.node.directory.resolve("broker.log")).use { lines ->
        lines.filter { "Test broker Ignite boot ID: " in it }
            .map { UUID.fromString(it.substringAfter("Test broker Ignite boot ID: ")) }
            .findFirst().orElseThrow()
    }

    private fun subscribe(socket: Socket, clientId: String, topicFilter: String, tcp: JsonArray, qos: Int = 1) {
        writePacket(socket, clientId, 0x82, packetIdBytes(1) + mqttUtf8(topicFilter) + byteArrayOf(qos.toByte()), tcp)
        val suback = readPacket(socket, clientId, tcp)
        assertEquals(0x90, suback.first)
        assertEquals(listOf(0, 1, qos), suback.second.map { it.toInt() and 0xff })
    }

    private fun assertPacket(socket: Socket, clientId: String, header: Int, packetId: Int, tcp: JsonArray) {
        val packet = readPacket(socket, clientId, tcp)
        assertEquals(header, packet.first)
        assertEquals(packetIdBytes(packetId).toList(), packet.second.toList())
    }

    private fun acceptQos1(socket: Socket, clientId: String, topic: String, payload: String, tcp: JsonArray) {
        val packet = readPacket(socket, clientId, tcp)
        assertEquals(0x32, packet.first)
        val packetId = assertPublication(packet, topic, payload)
        writePacket(socket, clientId, 0x40, packetIdBytes(packetId), tcp)
    }

    private fun assertMqttQuiet(socket: Socket, clientId: String) {
        val timeout = socket.soTimeout
        try {
            socket.soTimeout = 400
            assertThrows(SocketTimeoutException::class.java, { socket.getInputStream().read() },
                "$clientId received a second exchange or the connection closed")
        } finally {
            socket.soTimeout = timeout
        }
    }

    private fun verifyNoNewExchange(subscriber: Socket, subscriberId: String, packetId: Int, topic: String,
        payload: String, tcp: JsonArray, sourceControl: Control, targetControl: Control) {
        val quietDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1)
        while (System.nanoTime() < quietDeadline) {
            subscriber.soTimeout = TimeUnit.NANOSECONDS.toMillis(quietDeadline - System.nanoTime()).coerceAtLeast(1).toInt()
            val repeated = try { readPacket(subscriber, subscriberId, tcp) } catch (_: SocketTimeoutException) { break }
            assertEquals(0x3a, repeated.first, "A second new DUP=false PUBLISH is an additional business acceptance")
            assertEquals(packetId, assertPublication(repeated, topic, payload),
                "A permitted TCP retransmission must retain the original outbound packet identifier")
            writePacket(subscriber, subscriberId, 0x40, packetIdBytes(packetId), tcp)
        }
        subscriber.soTimeout = 5_000
        sourceControl.command("VERIFY")
        targetControl.command("VERIFY")
        val sourceVerified = sourceControl.await("VERIFIED")
        val targetVerified = targetControl.await("VERIFIED")
        assertEquals(2, sourceVerified.getInteger("requestCount"))
        assertEquals(1, sourceVerified.getInteger("deliveredSuccessReplies"))
        assertEquals(2, targetVerified.getInteger("requestCount"))
        assertEquals(1, targetVerified.getInteger("droppedSuccessReplies"))
        assertEquals(1, targetVerified.getInteger("passedSuccessReplies"))
        assertEquals(0, targetVerified.getInteger("outboundCount"))
    }

    private data class Node(val id: String, val ports: List<Int>, val directory: Path) {
        val mqttPort: Int get() = ports[0]
        val websocketPort: Int get() = ports[1]
        val apiPort: Int get() = ports[2]
        val healthPort: Int get() = ports[3]
        val eventBusPort: Int get() = ports[4]
    }

    private data class BrokerProcess(val node: Node, val process: Process, val args: List<String>,
        var terminationRequested: Boolean = false, var forceRequested: Boolean = false)

    private class Control(val nonce: String, val role: String, private val nodeId: String, private val clientId: String,
        private val evidence: Path) : AutoCloseable {
        private val server = ServerSocket().apply {
            reuseAddress = false
            bind(InetSocketAddress("127.0.0.1", 0))
            soTimeout = 10_000
        }
        val port: Int get() = server.localPort
        private var socket: Socket? = null
        private var input: BufferedReader? = null
        private var expectedPid: Long? = null
        private var nodeBootId: String? = null
        private val received = mutableMapOf<String, JsonObject>()
        private val events = JsonArray()

        fun bind(process: BrokerProcess) {
            check(process.node.id == nodeId && expectedPid == null)
            expectedPid = process.process.pid()
        }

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
                    check(remaining > 0) { "Timed out waiting for $role control event $expected" }
                    requireNotNull(socket).soTimeout = TimeUnit.NANOSECONDS.toMillis(remaining).coerceAtLeast(1).toInt()
                    val next = requireNotNull(input).read()
                    check(next != -1) { "$role control closed before $expected" }
                    if (next == '\n'.code) break
                    check(line.length < 16_384) { "$role control frame exceeds its bound" }
                    line.append(next.toChar())
                }
                val event = JsonObject(line.toString())
                events.add(event)
                check(event.getString("nonce") == nonce && event.getString("role") == role) { "Control identity mismatch" }
                val name = requireNotNull(event.getString("event"))
                check(name != "FAILED") { "$role child failed: ${event.getString("reason")}" }
                check(name in requireNotNull(EVENTS[role])) { "Unexpected $role control event $name" }
                check(event.getLong("pid") == expectedPid && event.getString("nodeId") == nodeId) {
                    "$role control event came from another process or node"
                }
                val bootId = requireNotNull(event.getString("nodeBootId"))
                UUID.fromString(bootId)
                if (nodeBootId == null) {
                    check(name == "READY") { "$role first event must establish its READY identity" }
                    nodeBootId = bootId
                } else check(bootId == nodeBootId) { "$role control event changed node incarnation" }
                if (name == "ARMED") {
                    val owner = SessionOwnerJson.decode(requireNotNull(event.getJsonObject("owner")))
                    check(owner.clientId == clientId && owner.nodeId == nodeId && owner.nodeBootId.toString() == nodeBootId) {
                        "$role owner does not match the observed process incarnation"
                    }
                }
                check(received.putIfAbsent(name, event) == null) { "Duplicate $role control event $name" }
            }
        }

        fun command(command: String, details: JsonObject = JsonObject()) {
            val message = JsonObject().put("command", command).put("nonce", nonce).put("role", role).mergeIn(details)
            events.add(message)
            requireNotNull(socket).getOutputStream().write((message.encode() + "\n").toByteArray(Charsets.UTF_8))
        }

        override fun close() {
            val failures = mutableListOf<Throwable>()
            runCatching { socket?.close() }.onFailure { failures.add(it) }
            runCatching { server.close() }.onFailure { failures.add(it) }
            runCatching {
                Files.writeString(evidence, JsonObject().put("nonce", nonce).put("role", role).put("nodeId", nodeId)
                    .put("pid", expectedPid).put("nodeBootId", nodeBootId).put("clientId", clientId)
                    .put("events", events).encodePrettily())
            }.onFailure { failures.add(it) }
            if (failures.isNotEmpty()) throw IllegalStateException("Control cleanup failed", failures.first()).apply {
                failures.drop(1).forEach(::addSuppressed)
            }
        }
    }

    private fun configure(node: Node, secret: String, clusterMode: String = "full",
        maxOutboundBytes: Long? = null, eventBusPublicPort: Int = node.eventBusPort, advertisedHost: String? = null,
        metricsPort: Int? = null) {
        val config = Files.createDirectories(node.directory.resolve("config"))
        fun file(name: String, section: String, value: JsonObject) {
            Files.writeString(config.resolve(name), JsonObject().put(section, value).encodePrettily())
        }
        file("vertx.yaml", "vertx", JsonObject().put("eventLoopPoolSize", 2).put("workerPoolSize", 8)
            .put("storageType", "ignite").put("preferNativeTransport", false)
            .put("blockingTasks", JsonObject().put("maxConcurrent", 4).put("maxQueued", 32))
            .put("eventBus", JsonObject().put("host", "127.0.0.1").put("port", node.eventBusPort)
                .put("clusterPublicHost", "127.0.0.1").put("clusterPublicPort", eventBusPublicPort))
            .put("cluster", JsonObject().put("enabled", true).put("nodeId", node.id).put("ha", false)
                .put("quorumSize", 1).put("clusterManager", "ignite").put("clusterMode", clusterMode)
                .apply {
                    if (clusterMode == "sharding") put("sharding", JsonObject().put("virtualNodeCount", 150).put("shardKeyLevels", 2))
                }))
        val deployments = JsonObject()
        listOf("main", "connection", "remote", "sharding", "api", "rules").forEach {
            deployments.put(it, JsonObject().put("instances", 1).put("ha", false))
        }
        file("verticles.yaml", "verticles", deployments)
        file("mqtt.yaml", "mqtt", JsonObject().put("allowAnonymous", true).put("checkAuthorization", false)
            .put("maxConnections", 8).put("connectionTimeout", 10_000).put("maxClientIdLength", 128)
            .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", node.mqttPort)
                .put("ssl", JsonObject().put("enabled", false)))
            .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", node.websocketPort)
                .put("path", "/mqtt").put("ssl", JsonObject().put("enabled", false)))
            .put("rateLimit", JsonObject().put("enabled", false)))
        val api = JsonObject().put("api", JsonObject().put("port", node.apiPort)
            .put("ssl", JsonObject().put("enabled", false)).put("cors", JsonObject().put("enabled", false))
            .put("rateLimit", JsonObject().put("enabled", false))
            .put("jwt", JsonObject().put("secret", secret).put("expirationTime", 3_600_000)))
        advertisedHost?.let { api.put("advertisedEndpoints", JsonObject().put("host", it)) }
        Files.writeString(config.resolve("api.yaml"), api.encodePrettily())
        file("health.yaml", "health", JsonObject().put("enabled", true).put("port", node.healthPort)
            .put("path", "/health").put("readyPath", "/ready").put("timeoutMs", 3000).put("cacheSeconds", 0))
        file("ignite_cluster.yaml", "igniteCluster", JsonObject().put("instanceName", node.id)
            .put("clientMode", false).put("peerClassLoadingEnabled", false).put("metricsLogFrequency", 0)
            .put("authenticationEnabled", false).put("discoverySpi", JsonObject().put("type", "IP")
                .put("ipAddresses", JsonArray(listOf("127.0.0.1:47500", "127.0.0.1:47501"))))
            .put("dataStorageConfiguration", JsonObject().put("defaultDataRegionConfiguration", JsonObject()
                .put("name", "default").put("initialSize", 32L * 1024 * 1024)
                .put("maxSize", 256L * 1024 * 1024).put("persistenceEnabled", false).put("metricsEnabled", false)))
            .apply {
                if (maxOutboundBytes != null) put("cacheConfiguration", JsonObject()
                    .put("ownedSessions", JsonObject().put("maxOutboundBytesPerSession", maxOutboundBytes)))
            })
        file("security.yaml", "security", JsonObject().put("authentication", JsonObject().put("providers", JsonArray()))
            .put("authorization", JsonObject().put("enabled", false)))
        file("metrics.yaml", "metrics", JsonObject().put("enabled", metricsPort != null).apply {
            if (metricsPort != null) put("port", metricsPort).put("registries", JsonArray().add("prometheus"))
        })
        file("tracing.yaml", "tracing", JsonObject().put("enabled", false))
        val brokerLogLevel = if (maxOutboundBytes != null) "DEBUG" else "INFO"
        file("logging.yaml", "logging", JsonObject().put("level", JsonObject().put("com.wind.taiyi", brokerLogLevel))
            .put("appenders", JsonObject().put("file", JsonObject().put("enabled", false))))
    }

    private fun start(node: Node, targetNodeId: String, observedClientId: String, publisherId: String,
        topic: String, payload: String, jar: Path, control: Control,
        launcherClass: Class<*> = ClusterReplyLossTestBroker::class.java): BrokerProcess {
        val properties = mapOf("controlPort" to control.port.toString(), "nonce" to control.nonce, "role" to control.role,
            "clientId" to observedClientId, "publisherId" to publisherId, "targetNodeId" to targetNodeId,
            "topic" to topic, "payload" to payload).map { (key, value) -> "-Dtaiyi.test.replyLoss.$key=$value" }
        return start(node, jar, launcherClass, properties).also(control::bind)
    }

    private fun start(node: Node, jar: Path, launcherClass: Class<*>, properties: List<String> = emptyList()): BrokerProcess {
        val java = Path.of(System.getProperty("java.home"), "bin", if (System.getProperty("os.name").startsWith("Windows")) "java.exe" else "java")
        val launcher = Path.of(launcherClass.protectionDomain.codeSource.location.toURI())
        val command = listOf(java.toString(), "-Xms256m", "-Xmx512m", "-XX:MaxDirectMemorySize=512m",
            "-XX:ActiveProcessorCount=2", "-Djava.net.preferIPv4Stack=true", "-DIGNITE_LOCAL_HOST=127.0.0.1",
            "-DIGNITE_UPDATE_NOTIFIER=false", "-Denvironment=development", "-Dconfig.dir=${node.directory.resolve("config")}") +
            MODULE_OPENS + properties + listOf("-cp", "$launcher${File.pathSeparator}$jar", launcherClass.name)
        val builder = ProcessBuilder(command).directory(node.directory.toFile()).redirectErrorStream(true)
            .redirectOutput(node.directory.resolve("broker.log").toFile())
        builder.environment()["IGNITE_WORK_DIR"] = node.directory.resolve("ignite-work").toString()
        return BrokerProcess(node, builder.start(), command)
    }

    private fun awaitReady(http: HttpClient, node: BrokerProcess) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120)
        // A readiness probe can pick its own destination as the local ephemeral port before bind.
        awaitBrokerLog(node, "Taiyi MQTT Broker started successfully", deadline = deadline)
        while (System.nanoTime() < deadline) {
            check(node.process.isAlive) { "Broker ${node.node.id} exited before readiness: ${node.process.exitValue()}" }
            val response = try { get(http, node.node.healthPort, "/ready") }
                catch (_: ConnectException) { null } catch (_: HttpTimeoutException) { null }
            if (response != null) {
                check(response.statusCode() == 200 || response.statusCode() == 503) { response.body() }
                if (response.statusCode() == 200) {
                    assertEquals("UP", JsonObject(response.body()).getString("status"))
                    return
                }
            }
            Thread.sleep(100)
        }
        throw AssertionError("Broker ${node.node.id} did not become ready")
    }

    private fun awaitMembers(http: HttpClient, node: Node, token: String, expected: Set<String>): JsonObject {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        while (System.nanoTime() < deadline) {
            val response = get(http, node.apiPort, "/api/cluster/nodes", token)
            assertEquals(200, response.statusCode(), response.body())
            val body = JsonObject(response.body())
            val members = body.getJsonArray("nodes").map { it as JsonObject }
            val ids = members.map { it.getString("id") }.toSet()
            check(expected.containsAll(ids)) { "Private fixture joined unexpected members: $ids" }
            if (ids == expected) {
                assertEquals(expected.size, members.size)
                assertEquals(listOf(node.id), members.filter { it.getBoolean("current") == true }.map { it.getString("id") })
                return body
            }
            Thread.sleep(100)
        }
        throw AssertionError("Broker ${node.id} did not see expected members $expected")
    }

    private data class DistributionFailures(val timeout: Double, val rejected: Double, val error: Double)

    private fun readDistributionFailures(http: HttpClient, port: Int): DistributionFailures {
        val response = get(http, port, "/metrics")
        assertEquals(200, response.statusCode(), response.body())
        val samples = response.body().lineSequence()
            .filter { it.startsWith("taiyi_cluster_qos1_distribution_failures_total{") }
            .map { line ->
                val match = requireNotNull(DISTRIBUTION_FAILURE_SAMPLE.matchEntire(line)) {
                    "Expected one bounded reason label for the cluster QoS 1 failure counter: $line"
                }
                match.groupValues[1] to match.groupValues[2].toDouble()
            }.toList()
        val counts = samples.toMap()
        assertEquals(samples.size, counts.size, "Each failure reason must have one counter")
        return DistributionFailures(counts["timeout"] ?: 0.0, counts["rejected"] ?: 0.0, counts["error"] ?: 0.0)
    }

    private fun assertAdvertisedEndpoints(http: HttpClient, listing: JsonObject, hosts: Map<Node, String>, viewer: Node,
        token: String, sockets: MutableList<Socket>, tcp: JsonArray) {
        val entries = listing.getJsonArray("nodes").map { it as JsonObject }
            .associateBy { it.getString("id") }
        for ((broker, expectedHost) in hosts) {
            val entry = entries.getValue(broker.id)
            val host = entry.getString("host")
            val mqttPort = entry.getInteger("mqttTcpPort")
            val apiPort = entry.getInteger("apiPort")
            val detail = "Node ${broker.id} as seen by ${viewer.id}"
            assertEquals(broker.mqttPort, mqttPort, "$detail MQTT TCP port")
            assertEquals(broker.websocketPort, entry.getInteger("mqttWsPort"), "$detail MQTT WebSocket port")
            assertEquals(broker.apiPort, apiPort, "$detail API port")
            assertEquals(expectedHost, host, "$detail advertised host")

            val clientId = "advertised-${viewer.apiPort}-${broker.id}"
            connect(mqttPort, clientId, sockets, tcp, host = host).close()
            val response = get(http, apiPort, "/api/cluster/nodes", token, host)
            assertEquals(200, response.statusCode(), response.body())
            val current = JsonObject(response.body()).getJsonArray("nodes").map { it as JsonObject }
                .single { it.getBoolean("current") == true }
            assertEquals(broker.id, current.getString("id"), "$detail API served the advertised node")
        }
    }

    private fun get(http: HttpClient, port: Int, path: String, token: String? = null,
        host: String = "127.0.0.1"): HttpResponse<String> {
        val request = HttpRequest.newBuilder(URI("http://$host:$port$path")).timeout(Duration.ofSeconds(3))
        token?.let { request.header("Authorization", "Bearer $it") }
        return http.send(request.GET().build(), HttpResponse.BodyHandlers.ofString())
    }

    private fun post(http: HttpClient, port: Int, path: String, body: JsonObject): HttpResponse<String> =
        http.send(HttpRequest.newBuilder(URI("http://127.0.0.1:$port$path")).timeout(Duration.ofSeconds(10))
            .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body.encode())).build(),
            HttpResponse.BodyHandlers.ofString())

    private fun connect(port: Int, clientId: String, sockets: MutableList<Socket>, tcp: JsonArray,
        sessionPresent: Boolean = false, host: String = "127.0.0.1"): Socket {
        val socket = Socket().also { sockets.add(it) }
        socket.soTimeout = 5_000
        socket.connect(InetSocketAddress(host, port), 5_000)
        val id = clientId.toByteArray(Charsets.UTF_8)
        writePacket(socket, clientId, 0x10, byteArrayOf(0, 4, 77, 81, 84, 84, 4, 0, 0, 60,
            (id.size shr 8).toByte(), id.size.toByte()) + id, tcp)
        val connack = readPacket(socket, clientId, tcp)
        assertEquals(0x20, connack.first)
        assertEquals(listOf(if (sessionPresent) 1 else 0, 0), connack.second.map { it.toInt() and 0xff })
        return socket
    }

    private fun connectWithWill(port: Int, clientId: String, willTopic: String, willPayload: String,
        sockets: MutableList<Socket>, tcp: JsonArray): Socket {
        val socket = Socket().also { sockets.add(it) }
        socket.soTimeout = 5_000
        socket.connect(InetSocketAddress("127.0.0.1", port), 5_000)
        val body = mqttUtf8("MQTT") + byteArrayOf(4, 0x0c, 0, 60) +
            mqttUtf8(clientId) + mqttUtf8(willTopic) + mqttBinary(willPayload.toByteArray(Charsets.UTF_8))
        val remainingLength = encodeRemainingLength(body.size)
        assertTrue(body.size >= 128, "Will CONNECT must exercise a multi-byte Remaining Length")
        assertTrue(remainingLength.size >= 2 && remainingLength[0].toInt() and 0x80 != 0,
            "Will CONNECT must encode the Remaining Length continuation bit")
        writePacket(socket, clientId, 0x10, body, tcp)
        val connack = readPacket(socket, clientId, tcp)
        assertEquals(0x20, connack.first)
        assertEquals(listOf(0, 0), connack.second.map { it.toInt() and 0xff })
        return socket
    }

    private fun writePacket(socket: Socket, clientId: String, header: Int, body: ByteArray, tcp: JsonArray) {
        require(body.size <= 268_435_455) { "MQTT remaining length exceeds the protocol maximum" }
        val bytes = byteArrayOf(header.toByte()) + encodeRemainingLength(body.size) + body
        tcp.add(JsonObject().put("direction", "toBroker").put("clientId", clientId)
            .put("atNanos", System.nanoTime()).put("bytesBase64", Base64.getEncoder().encodeToString(bytes)))
        socket.getOutputStream().write(bytes)
    }

    private fun mqttUtf8(value: String): ByteArray = mqttBinary(value.toByteArray(Charsets.UTF_8))

    private fun mqttBinary(value: ByteArray): ByteArray {
        require(value.size <= 65_535) { "Fixture MQTT fields must fit a two-byte length" }
        return byteArrayOf((value.size ushr 8).toByte(), value.size.toByte()) + value
    }

    private fun encodeRemainingLength(value: Int): ByteArray {
        var remaining = value
        val encoded = ArrayList<Byte>(4)
        do {
            var digit = remaining % 128
            remaining /= 128
            if (remaining > 0) digit = digit or 0x80
            encoded += digit.toByte()
        } while (remaining > 0)
        return encoded.toByteArray()
    }

    private fun readPacket(socket: Socket, clientId: String, tcp: JsonArray): Pair<Int, ByteArray> {
        val input = DataInputStream(socket.getInputStream())
        val header = input.readUnsignedByte()
        var length = 0
        var multiplier = 1
        var digit: Int
        do {
            check(multiplier <= 128 * 128 * 128) { "Invalid MQTT remaining length" }
            digit = input.readUnsignedByte()
            length += (digit and 0x7f) * multiplier
            multiplier *= 128
        } while (digit and 0x80 != 0)
        check(length <= 1_048_576) { "Unexpectedly large MQTT response" }
        val body = ByteArray(length).also(input::readFully)
        tcp.add(JsonObject().put("direction", "fromBroker").put("clientId", clientId).put("atNanos", System.nanoTime())
            .put("header", header).put("bodyBase64", Base64.getEncoder().encodeToString(body)))
        return header to body
    }

    private fun assertPublication(packet: Pair<Int, ByteArray>, topic: String, payload: String): Int {
        val body = DataInputStream(packet.second.inputStream())
        assertEquals(topic, body.readUTF())
        val packetId = body.readUnsignedShort()
        assertTrue(packetId in 1..65535)
        assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
        return packetId
    }

    private fun packetIdBytes(packetId: Int) = byteArrayOf((packetId shr 8).toByte(), packetId.toByte())

    private fun terminate(process: BrokerProcess) {
        val failures = mutableListOf<Throwable>()
        // Control EOF lets the launcher drain interceptors and Application.shutdown naturally.
        if (process.process.isAlive) runCatching {
            process.process.waitFor(30, TimeUnit.SECONDS)
        }.onFailure { failures.add(it) }
        if (process.process.isAlive) runCatching {
            process.terminationRequested = true
            process.process.destroy()
            process.process.waitFor(30, TimeUnit.SECONDS)
        }.onFailure { failures.add(it) }
        if (process.process.isAlive) runCatching {
            process.forceRequested = true
            process.process.destroyForcibly()
            check(process.process.waitFor(10, TimeUnit.SECONDS)) { "Owned broker ${process.process.pid()} did not terminate" }
        }.onFailure { failures.add(it) }
        runCatching { check(!process.process.isAlive) }.onFailure { failures.add(it) }
        listOf(process.process.outputStream, process.process.inputStream, process.process.errorStream).forEach {
            runCatching { it.close() }.onFailure { failure -> failures.add(failure) }
        }
        if (failures.isNotEmpty()) throw IllegalStateException("Owned broker cleanup failed", failures.first()).apply {
            failures.drop(1).forEach(::addSuppressed)
        }
    }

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
            throw IllegalStateException("Reply-loss test requires exclusive ports $ports; no broker was started", failure)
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
        private val DISTRIBUTION_FAILURE_SAMPLE =
            Regex("""taiyi_cluster_qos1_distribution_failures_total\{reason="(timeout|rejected|error)",?}\s+(\S+)\s*""")
        private val EVENTS = mapOf(
            "source" to setOf("READY", "ARMED", "WILL_BOUND", "WILL_PENDING", "WILL_IN_FLIGHT", "WILL_COMPLETED",
                "SOURCE_REQUEST_1", "SOURCE_REQUEST_2", "RETRY_REPLY_DELIVERED", "VERIFIED"),
            "target" to setOf("READY", "ARMED", "FIRST_REQUEST", "FIRST_REPLY_DROPPED", "FIRST_ACCEPTED", "SECOND_HELD",
                "ACK_COMMITTED", "SECOND_RELEASED", "SECOND_SUCCESS", "READINESS_GATE_ARMED", "READINESS_GATE_REQUESTED",
                "CLAIM_GATE_OBSERVED", "READINESS_GATE_RELEASED", "VERIFIED"))
        private val MODULE_OPENS = listOf("java.io", "java.nio", "java.util", "java.lang.invoke", "java.lang", "sun.nio.ch", "java.time", "java.math")
            .map { "--add-opens=java.base/$it=ALL-UNNAMED" } + "--add-opens=java.sql/java.sql=ALL-UNNAMED"
    }
}

internal object ClusterShardingTestBroker {
    @JvmStatic
    fun main(args: Array<String>) {
        (LoggerFactory.getLogger(SubscriptionShardingVerticle::class.java) as Logger).level = Level.DEBUG
        if (System.getProperty("taiyi.test.replyLoss.controlPort") != null) {
            ClusterReplyLossTestBroker.main(args)
            return
        }
        Application.main(emptyArray())
        try {
            LoggerFactory.getLogger(ClusterShardingTestBroker::class.java)
                .info("Test broker Ignite boot ID: {}", Application.storageManager.nodeBootId)
            System.`in`.read()
        } finally {
            runBlocking { Application.shutdown() }
        }
    }
}
