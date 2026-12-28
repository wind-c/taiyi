package com.wind.taiyi.e2e.session

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerPosition
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.codec.DurablePublicationJson
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessageCodec
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.PublicationSource
import com.wind.taiyi.verticles.MainVerticle
import com.wind.taiyi.verticles.transport.handler.connect.ConnectMessage
import io.vertx.core.Context
import io.vertx.core.Handler
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.DeliveryContext
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.runBlocking
import java.io.BufferedReader
import java.net.InetSocketAddress
import java.net.Socket
import java.util.Base64
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/** Fault injection observes real production requests and drops only the first successful response. */
object ClusterReplyLossTestBroker {
    @JvmStatic
    fun main(args: Array<String>) {
        fun property(name: String) = requireNotNull(System.getProperty("taiyi.test.replyLoss.$name"))
            .also { require(it.isNotBlank()) }
        val port = property("controlPort").toInt().also { require(it in 1..65535) }
        val socket = Socket()
        var primaryFailure: Throwable? = null
        try {
            Application.main(emptyArray())
            socket.connect(InetSocketAddress("127.0.0.1", port), 5_000)
            Control(socket, property("nonce"), property("role"), property("clientId"), property("publisherId"),
                property("targetNodeId"), property("topic"), property("payload")).run()
        } catch (problem: Throwable) {
            primaryFailure = problem
            throw problem
        } finally {
            val cleanup = mutableListOf<Throwable>()
            runCatching { runBlocking { Application.shutdown() } }.onFailure { cleanup.add(it) }
            runCatching { socket.close() }.onFailure { cleanup.add(it) }
            if (cleanup.isNotEmpty()) {
                val problem = IllegalStateException("Reply-loss broker shutdown failed", cleanup.first())
                cleanup.drop(1).forEach(problem::addSuppressed)
                primaryFailure?.addSuppressed(problem) ?: throw problem
            }
        }
    }

    private data class Runtime(val client: MqttClient, val owner: SessionOwner)
    private data class Held(val delivery: DeliveryContext<Any>, val context: Context)

    private class Control(private val socket: Socket, private val nonce: String, private val role: String,
        private val clientId: String, private val publisherId: String, private val targetNodeId: String,
        private val topic: String, private val payload: String) {
        private val events = ArrayBlockingQueue<JsonObject>(16)
        private val runtime = AtomicReference<Runtime?>()
        private val held = AtomicReference<Held?>()
        private val readinessLock = Any()
        private var readinessArmed = false
        private var readinessHeld: Held? = null
        private val readinessReplyAddress = AtomicReference<String?>()
        private val firstEnvelope = AtomicReference<JsonObject?>()
        private val firstReplyAddress = AtomicReference<String?>()
        private val secondReplyAddress = AtomicReference<String?>()
        private val secondSentAtNanos = AtomicLong()
        private val firstPacketId = AtomicInteger()
        private val requests = AtomicInteger()
        private val droppedReplies = AtomicInteger()
        private val passedReplies = AtomicInteger()
        private val deliveredReplies = AtomicInteger()
        private val releaseAuthorized = AtomicBoolean()
        private val failure = AtomicReference<Throwable?>()
        private val reporting = AtomicBoolean(true)
        private val writerStopping = AtomicBoolean()
        private val handler = object : StepHandler<ConnectMessage>() {
            override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) {
                if (context.message.endpoint.clientIdentifier() == clientId) {
                    try { arm(context) } catch (problem: Exception) { fail(problem); throw problem }
                }
                next()
            }
        }
        private val inbound = Handler<DeliveryContext<Any>> { delivery ->
            try {
                if (role == "target" && observeReadiness(delivery)) return@Handler
                if (role == "target" && observeTargetRequest(delivery)) return@Handler
                if (role == "source" && observeSourceReply(delivery)) return@Handler
            } catch (problem: Exception) {
                fail(problem)
                return@Handler
            }
            delivery.next()
        }
        private val outbound = Handler<DeliveryContext<Any>> { delivery ->
            try {
                if (role == "target" && observeReadinessRequest(delivery)) return@Handler
                if (role == "source") observeSourceRequest(delivery)
                if (role == "target" && observeTargetReply(delivery)) return@Handler
            } catch (problem: Exception) {
                fail(problem)
                return@Handler
            }
            delivery.next()
        }

        fun run() {
            require(role == "source" || role == "target")
            val writer = Thread.ofVirtual().name("reply-loss-control-writer").start { writeEvents() }
            var primaryFailure: Throwable? = null
            try {
                Application.handlerRegistry.register(MessageType.CONNECT, handler, HandlerPosition.LAST)
                emit("READY")
                val reader = Thread.ofVirtual().name("reply-loss-control-reader").start {
                    try {
                        val input = socket.getInputStream().bufferedReader(Charsets.UTF_8)
                        while (true) receive(JsonObject(readLine(input) ?: break))
                    } catch (problem: Exception) {
                        fail(problem)
                    } finally {
                        reporting.set(false)
                    }
                }
                reader.join()
                failure.get()?.let { throw IllegalStateException("Reply-loss child control failed", it) }
            } catch (problem: Throwable) {
                primaryFailure = problem
                throw problem
            } finally {
                reporting.set(false)
                val cleanup = mutableListOf<Throwable>()
                fun finish(action: () -> Unit) { runCatching(action).onFailure { cleanup.add(it) } }
                // EOF cannot leave an intercepted DeliveryContext (and its buffers) retained in a child.
                finish { releaseReadiness().get(10, TimeUnit.SECONDS) }
                finish { release(notify = false).get(10, TimeUnit.SECONDS) }
                finish { Application.handlerRegistry.unregister(MessageType.CONNECT, handler) }
                finish {
                    runtime.get()?.client?.vertx?.eventBus()?.let {
                        it.removeInboundInterceptor(inbound)
                        it.removeOutboundInterceptor(outbound)
                    }
                }
                writerStopping.set(true)
                finish { writer.join(5_000); check(!writer.isAlive) { "Reply-loss control writer remained alive" } }
                if (cleanup.isNotEmpty()) {
                    val problem = IllegalStateException("Reply-loss control cleanup failed", cleanup.first())
                    cleanup.drop(1).forEach(problem::addSuppressed)
                    primaryFailure?.addSuppressed(problem) ?: throw problem
                }
            }
        }

        private fun arm(context: ChainContext<ConnectMessage>) {
            val client = requireNotNull(Application.clientManager.getClient(clientId))
            check(client.endpoint === context.message.endpoint) { "Observed client has another endpoint" }
            val current = Runtime(client, requireNotNull(client.sessionOwner))
            check(runtime.compareAndSet(null, current)) { "Observed client was connected more than once" }
            client.vertx.eventBus().addInboundInterceptor(inbound)
            client.vertx.eventBus().addOutboundInterceptor(outbound)
            emit("ARMED", JsonObject().put("owner", SessionOwnerJson.encode(current.owner)))
        }

        private fun matches(message: TransmissiblePublishMessage): Boolean = message.clientId == publisherId &&
            (message.actualTopic ?: message.message.topicName()) == topic &&
            message.message.payload().toString(Charsets.UTF_8) == payload

        private fun observeReadiness(delivery: DeliveryContext<Any>): Boolean {
            val replyAddress = readinessReplyAddress.get() ?: return false
            if (delivery.message().address() != replyAddress) return false
            val body = delivery.body() as? JsonObject ?: return false
            check(body.getBoolean("ready") == true) { "Main readiness reply was not ready=true: $body" }
            readinessReplyAddress.compareAndSet(replyAddress, null)
            emit("CLAIM_GATE_OBSERVED", body.copy())
            delivery.next()
            return true
        }

        private fun observeReadinessRequest(delivery: DeliveryContext<Any>): Boolean {
            if (delivery.message().address() != MainVerticle.READINESS_ADDRESS) return false
            val context = Vertx.currentContext() ?: return false
            if (context.config().getString("publicationReadinessAddress") != MainVerticle.READINESS_ADDRESS) return false
            synchronized(readinessLock) {
                if (!readinessArmed) return false
                check(readinessHeld == null) { "More than one publication readiness request was gated" }
                val replyAddress = requireNotNull(delivery.message().replyAddress()) {
                    "Publication readiness request has no reply address"
                }
                readinessReplyAddress.set(replyAddress)
                readinessHeld = Held(delivery, context)
            }
            emit("READINESS_GATE_REQUESTED")
            return true
        }

        private fun observeTargetRequest(delivery: DeliveryContext<Any>): Boolean {
            if (delivery.message().address() != EventBusAddress.distributeMessageAddr(targetNodeId)) return false
            val message = delivery.message().body() as? TransmissiblePublishMessage ?: return false
            if (!matches(message)) return false
            check(Application.nodeId == targetNodeId)
            val replyAddress = requireNotNull(delivery.message().replyAddress()) { "Real target request has no reply address" }
            val envelope = envelope(message)
            val details = JsonObject().put("replyAddress", replyAddress).put("envelope", envelope)
            when (val count = requests.incrementAndGet()) {
                1 -> {
                    check(firstReplyAddress.compareAndSet(null, replyAddress))
                    firstEnvelope.set(envelope)
                    emit("FIRST_REQUEST", details)
                    return false
                }
                2 -> {
                    check(replyAddress != firstReplyAddress.get()) { "Retry reused a request reply address" }
                    check(envelope == firstEnvelope.get()) { "Retry changed its stable publication envelope" }
                    check(secondReplyAddress.compareAndSet(null, replyAddress))
                    check(held.compareAndSet(null, Held(delivery, requireNotNull(Vertx.currentContext()))))
                    emit("SECOND_HELD", details)
                    return true // Do not call next(): hold only this request without blocking the event loop.
                }
                else -> error("Expected exactly two real target requests; observed $count")
            }
        }

        private fun observeSourceRequest(delivery: DeliveryContext<Any>) {
            if (delivery.message().address() != EventBusAddress.distributeMessageAddr(targetNodeId)) return
            val message = delivery.body() as? TransmissiblePublishMessage ?: return
            if (!matches(message)) return
            val replyAddress = requireNotNull(delivery.message().replyAddress()) { "Real source request has no reply address" }
            val envelope = envelope(message)
            val count = requests.incrementAndGet()
            when (count) {
                1 -> { check(firstReplyAddress.compareAndSet(null, replyAddress)); firstEnvelope.set(envelope) }
                2 -> {
                    check(replyAddress != firstReplyAddress.get())
                    check(envelope == firstEnvelope.get()) { "Source retry changed the envelope" }
                    check(secondReplyAddress.compareAndSet(null, replyAddress))
                    check(secondSentAtNanos.compareAndSet(0, System.nanoTime()))
                }
                else -> error("Expected exactly two real source requests; observed $count")
            }
            emit("SOURCE_REQUEST_$count", JsonObject().put("replyAddress", replyAddress).put("envelope", envelope))
        }

        private fun observeTargetReply(delivery: DeliveryContext<Any>): Boolean {
            val address = delivery.message().address()
            val first = firstReplyAddress.get() ?: return false
            val second = secondReplyAddress.get()
            if (address != first && address != second) return false
            val response = delivery.body() as? JsonObject ?: error("Expected the real EventBusResponse JSON")
            check(response.getBoolean("success") == true) { "Target distribution did not return success: $response" }
            val details = JsonObject().put("replyAddress", address).put("response", response.copy())
            if (address == first) {
                check(droppedReplies.incrementAndGet() == 1) { "The first request replied more than once" }
                emit("FIRST_REPLY_DROPPED", details)
                return true // Drop exactly the actual successful reply; never manufacture a replacement response.
            }
            check(releaseAuthorized.get() || !reporting.get()) { "Second request ran before ACK-committed release" }
            check(passedReplies.incrementAndGet() == 1) { "The second request replied more than once" }
            emit("SECOND_SUCCESS", details)
            return false
        }

        private fun observeSourceReply(delivery: DeliveryContext<Any>): Boolean {
            val address = delivery.message().address()
            check(address != firstReplyAddress.get()) { "The deliberately dropped success reply reached the source" }
            if (address != secondReplyAddress.get()) return false
            val response = delivery.message().body() as? JsonObject ?: error("Expected decoded EventBusResponse JSON")
            check(response.getBoolean("success") == true) { "The retry did not succeed: $response" }
            check(deliveredReplies.incrementAndGet() == 1) { "Source received duplicate successful retry replies" }
            val currentContext = requireNotNull(Vertx.currentContext())
            val sentAt = secondSentAtNanos.get().also { check(it != 0L) }
            val elapsedBefore = System.nanoTime() - sentAt
            check(elapsedBefore in 0 until TimeUnit.MILLISECONDS.toNanos(1500)) { "Retry reply arrived too near or beyond its 2s timeout" }
            delivery.next() // Deliver the real reply to the request future before reporting it to the parent.
            val elapsedAfter = System.nanoTime() - sentAt
            check(elapsedAfter in 0 until TimeUnit.MILLISECONDS.toNanos(1500)) { "Retry reply handler exceeded its safe request budget" }
            currentContext.runOnContext {
                emit("RETRY_REPLY_DELIVERED", JsonObject().put("replyAddress", address).put("response", response.copy())
                    .put("secondRequestSentAtNanos", sentAt).put("elapsedBeforeNextNanos", elapsedBefore)
                    .put("elapsedAfterNextNanos", elapsedAfter))
            }
            return true
        }

        private fun envelope(message: TransmissiblePublishMessage): JsonObject {
            val publication = message.durablePublication
            check((message.publicationId == null) == (publication == null)) { "Durable identity fields must travel together" }
            check(message.message.qosLevel().value() == 1 && !message.message.isDup && !message.message.isRetain)
            check(message.sequence > 0) { "Ordinary publication has no stable sequence" }
            if (publication != null) {
                check(message.publicationId == publication.publicationId) { "Durable envelope changed its publication identity" }
                check(publication.sourceOwner.clientId == publisherId)
                check(publication.source is PublicationSource.Will) { "Fixture entered a non-Will durable dispatch" }
            }
            val wire = Buffer.buffer()
            TransmissiblePublishMessageCodec().encodeToWire(wire, message)
            val owners = JsonObject()
            message.subscriberOwners.orEmpty().toSortedMap().forEach { (id, owner) -> owners.put(id, SessionOwnerJson.encode(owner)) }
            return JsonObject().put("targetNodeId", message.targetNodeId)
                .put("subscriberIds", JsonArray(message.subscriberIds.orEmpty().sorted())).put("subscriberOwners", owners)
                .put("clientId", message.clientId).put("nodeId", message.nodeId).put("actualTopic", message.actualTopic)
                .put("timestamp", message.timestamp).put("sequence", message.sequence)
                // Normalize binary payloads to JSON base64 strings so identity comparison is value based.
                .put("message", JsonObject(JsonPublishMessage.from(message.message).toJson().encode()))
                .put("publicationId", message.publicationId)
                .put("durablePublication", publication?.let(DurablePublicationJson::encode))
                .put("wireBase64", Base64.getEncoder().encodeToString(wire.bytes))
        }

        private fun receive(command: JsonObject) {
            check(command.getString("nonce") == nonce && command.getString("role") == role) { "Control identity mismatch" }
            check(Vertx.currentContext()?.isEventLoopContext != true) { "Storage snapshot must stay off the event loop" }
            when (command.getString("command")) {
                "CAPTURE_WILL" -> {
                    check(role == "source")
                    val current = requireNotNull(runtime.get())
                    val willId = requireNotNull(snapshot().willId) { "Observed source has no Will" }
                    val will = requireNotNull(Application.storageManager.ownedSessionStorage.getWill(current.owner, willId))
                    check(will.sourceOwner == current.owner && will.willId == willId)
                    emit("WILL_BOUND", willDetails(will))
                }
                "OBSERVE_WILL" -> {
                    check(role == "source")
                    val stage = requireNotNull(command.getString("stage"))
                    check(stage == "PENDING" || stage == "IN_FLIGHT" || stage == "COMPLETED")
                    val current = requireNotNull(runtime.get())
                    val willId = requireNotNull(command.getString("willId"))
                    val storage = Application.storageManager.ownedSessionStorage
                    var will = requireNotNull(storage.getWill(current.owner, willId))
                    if (stage == "COMPLETED") {
                        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3)
                        while (will.publicationState.name == "IN_FLIGHT" && System.nanoTime() < deadline) {
                            Thread.sleep(10)
                            will = requireNotNull(storage.getWill(current.owner, willId))
                        }
                    }
                    check(will.sourceOwner == current.owner && will.willId == willId)
                    check(will.publicationState.name == stage) { "Expected Will $willId to be $stage, got ${will.publicationState}" }
                    emit("WILL_$stage", willDetails(will))
                }
                "ARM_READINESS_GATE" -> {
                    check(role == "target")
                    synchronized(readinessLock) {
                        check(!readinessArmed && readinessHeld == null && readinessReplyAddress.get() == null)
                        readinessArmed = true
                    }
                    emit("READINESS_GATE_ARMED")
                }
                "RELEASE_READINESS" -> {
                    check(role == "target")
                    releaseReadiness(requireHeld = true).get(10, TimeUnit.SECONDS)
                    emit("READINESS_GATE_RELEASED")
                }
                "OBSERVE_FIRST" -> {
                    check(role == "target" && droppedReplies.get() == 1)
                    val packetId = requireNotNull(command.getInteger("packetId"))
                    check(firstPacketId.compareAndSet(0, packetId)) { "First acceptance was already observed" }
                    val snapshot = snapshot()
                    check(snapshot.outbound.size == 1) { "Expected exactly one first outbound exchange: ${snapshot.outbound.map { it.messageId }}" }
                    val record = snapshot.outbound.single()
                    check(record.messageId == packetId && record.actualTopic == topic)
                    check(record.effectiveQos.value() == 1 && record.message.payload().toString(Charsets.UTF_8) == payload)
                    val details = JsonObject().put("outboundPacketIds", JsonArray(listOf(record.messageId)))
                    record.deliveryIdentity?.let { identity ->
                        details.put("publicationId", identity.publicationId)
                            .put("targetClientId", identity.targetClientId).put("targetSessionId", identity.targetSessionId)
                    }
                    emit("FIRST_ACCEPTED", details)
                }
                "DRAIN_AND_RELEASE" -> {
                    check(role == "target" && held.get() != null && droppedReplies.get() == 1)
                    check(command.getInteger("packetId") == firstPacketId.get() && firstPacketId.get() in 1..65535)
                    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1)
                    while (snapshot().outbound.isNotEmpty()) {
                        check(System.nanoTime() < deadline) { "TCP PUBACK did not clear the first durable outbound exchange" }
                        Thread.sleep(10) // This dedicated virtual control worker never runs on the event loop.
                    }
                    check(releaseAuthorized.compareAndSet(false, true)) { "Retry release was already authorized" }
                    emit("ACK_COMMITTED", JsonObject().put("packetId", firstPacketId.get()).put("outboundCount", 0))
                    release(notify = true).get(1, TimeUnit.SECONDS)
                }
                "VERIFY" -> {
                    check(requests.get() == 2)
                    val details = JsonObject().put("requestCount", requests.get())
                    if (role == "source") {
                        check(deliveredReplies.get() == 1)
                        details.put("deliveredSuccessReplies", deliveredReplies.get())
                    } else {
                        check(droppedReplies.get() == 1 && passedReplies.get() == 1 && held.get() == null && releaseAuthorized.get())
                        val snapshot = snapshot()
                        check(snapshot.outbound.isEmpty()) { "Retry created another outbound exchange: ${snapshot.outbound.map { it.messageId }}" }
                        details.put("droppedSuccessReplies", droppedReplies.get()).put("passedSuccessReplies", passedReplies.get())
                            .put("outboundCount", snapshot.outbound.size)
                    }
                    emit("VERIFIED", details)
                }
                else -> error("Unknown reply-loss control command")
            }
        }

        private fun snapshot() = requireNotNull(runtime.get()).let {
            check(it.client.sessionOwner == it.owner) { "Observed client owner changed" }
            Application.storageManager.ownedSessionStorage.snapshot(it.owner).also { snapshot ->
                check(snapshot.owner == it.owner && snapshot.online) { "Snapshot is not the observed online session" }
            }
        }

        private fun willDetails(will: com.wind.taiyi.storage.StoredSessionWill): JsonObject = JsonObject()
            .put("specTopic", will.spec?.publication?.topicName)
            .put("specQos", will.spec?.publication?.qosLevel)
            .put("specPayloadBase64", will.spec?.publication?.payload?.let(Base64.getEncoder()::encodeToString))
            .put("willId", will.willId)
            .put("publicationId", "will:${will.willId}")
            .put("owner", SessionOwnerJson.encode(will.sourceOwner))
            .put("state", will.publicationState.name)
            .put("attempt", will.publicationAttempt)
            .put("claimId", will.publicationClaimId)
            .put("leaseUntilMillis", will.leaseUntilMillis)
            .put("firstPublishedAtMillis", will.firstPublishedAtMillis)
            .put("completedAtMillis", will.completedAtMillis)
            .put("closedAtMillis", will.closedAtMillis)
            .put("terminationCause", will.terminationCause?.name)
            .put("nextAttemptAtMillis", will.nextAttemptAtMillis)
            .put("lastFailureAtMillis", will.lastFailureAtMillis)
            .put("specPresent", will.spec != null)

        private fun releaseReadiness(requireHeld: Boolean = false): CompletableFuture<Unit> {
            val released = CompletableFuture<Unit>()
            val current = synchronized(readinessLock) {
                readinessArmed = false
                readinessHeld.also {
                    check(!requireHeld || it != null) { "No maintenance readiness request is held" }
                    readinessHeld = null
                }
            }
            if (current == null) {
                released.complete(Unit)
                return released
            }
            current.context.runOnContext {
                try {
                    current.delivery.next()
                    released.complete(Unit)
                } catch (problem: Exception) {
                    released.completeExceptionally(problem)
                    fail(problem)
                }
            }
            return released
        }

        private fun release(notify: Boolean): CompletableFuture<Unit> {
            val released = CompletableFuture<Unit>()
            val current = held.getAndSet(null)
            if (current == null) {
                released.complete(Unit)
                return released
            }
            current.context.runOnContext {
                try {
                    if (notify) emit("SECOND_RELEASED", JsonObject().put("packetId", firstPacketId.get()))
                    current.delivery.next()
                    released.complete(Unit)
                } catch (problem: Exception) {
                    released.completeExceptionally(problem)
                    fail(problem)
                }
            }
            return released
        }

        private fun emit(event: String, details: JsonObject = JsonObject()) {
            val message = JsonObject().put("event", event).put("nonce", nonce).put("role", role)
                .put("nodeId", Application.nodeId).put("nodeBootId", Application.storageManager.nodeBootId.toString())
                .put("pid", ProcessHandle.current().pid()).put("atNanos", System.nanoTime()).mergeIn(details)
            if (reporting.get() && !events.offer(message)) fail(IllegalStateException("Reply-loss control event capacity exhausted"))
        }

        private fun fail(problem: Throwable) { failure.compareAndSet(null, problem) }

        private fun writeEvents() {
            try {
                val output = socket.getOutputStream().bufferedWriter(Charsets.UTF_8)
                var failureReported = false
                while (!writerStopping.get() || events.isNotEmpty()) {
                    val problem = failure.get()
                    val message = if (problem != null && !failureReported) {
                        failureReported = true
                        JsonObject().put("event", "FAILED").put("nonce", nonce).put("role", role)
                            .put("reason", "${problem.javaClass.simpleName}: ${problem.message}")
                    } else events.poll(100, TimeUnit.MILLISECONDS) ?: continue
                    output.write(message.encode())
                    output.newLine()
                    output.flush()
                }
            } catch (problem: Exception) {
                if (reporting.get()) failure.compareAndSet(null, problem)
                runCatching { socket.close() }.onFailure { if (it !== problem) problem.addSuppressed(it) }
            }
        }

        private fun readLine(input: BufferedReader): String? {
            val line = StringBuilder()
            while (true) {
                when (val next = input.read()) {
                    -1 -> { check(line.isEmpty()) { "Truncated reply-loss control frame" }; return null }
                    '\n'.code -> return line.toString()
                    else -> { check(line.length < 16_384) { "Reply-loss control frame exceeds its bound" }; line.append(next.toChar()) }
                }
            }
        }
    }
}
