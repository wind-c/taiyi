package com.wind.taiyi.e2e.session

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerPosition
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SessionOwnerHeaders
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.verticles.transport.handler.connect.ConnectMessage
import io.vertx.core.Context
import io.vertx.core.Handler
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryContext
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.runBlocking
import java.io.BufferedReader
import java.net.InetSocketAddress
import java.net.Socket
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/** Runs the production application with a public, connection-specific close-acknowledgement gate. */
object SessionTakeoverTestBroker {
    const val CONTROL_PORT_PROPERTY = "taiyi.test.takeover.controlPort"
    const val NONCE_PROPERTY = "taiyi.test.takeover.nonce"
    const val CLIENT_ID_PROPERTY = "taiyi.test.takeover.clientId"

    @JvmStatic
    fun main(args: Array<String>) {
        val port = requireNotNull(System.getProperty(CONTROL_PORT_PROPERTY)).toInt()
        require(port in 1..65535)
        val nonce = requireNotNull(System.getProperty(NONCE_PROPERTY)).also { require(it.isNotBlank()) }
        val clientId = requireNotNull(System.getProperty(CLIENT_ID_PROPERTY)).also { require(it.isNotBlank()) }
        val socket = Socket()
        var primary: Throwable? = null
        try {
            Application.main(emptyArray())
            socket.connect(InetSocketAddress("127.0.0.1", port), 5_000)
            Control(socket, nonce, clientId).run()
        } catch (problem: Throwable) {
            primary = problem
            throw problem
        } finally {
            val cleanup = mutableListOf<Throwable>()
            runCatching { runBlocking { Application.shutdown() } }.onFailure { cleanup.add(it) }
            runCatching { socket.close() }.onFailure { cleanup.add(it) }
            if (cleanup.isNotEmpty()) {
                val problem = IllegalStateException("Takeover test broker shutdown failed", cleanup.first())
                cleanup.drop(1).forEach(problem::addSuppressed)
                if (primary != null) primary.addSuppressed(problem) else throw problem
            }
        }
    }

    private class CloseGate(val client: MqttClient, val owner: SessionOwner, val context: Context) {
        val closedAtMillis = AtomicLong()
        // Authorization precedes markTransportClosed: completing its latch can resume the handoff inline.
        val releaseAuthorized = AtomicBoolean()
        val releaseFinished = CompletableFuture<Unit>()
        val replyAddress = AtomicReference<String?>()
    }

    private class Control(private val socket: Socket, private val nonce: String, private val clientId: String) {
        private val events = ArrayBlockingQueue<JsonObject>(16)
        private val gate = AtomicReference<CloseGate?>()
        private val failure = AtomicReference<Throwable?>()
        private val reporting = AtomicBoolean(true)
        private val releaseOnClose = AtomicBoolean()
        private val writerStopping = AtomicBoolean()
        private val handler = object : StepHandler<ConnectMessage>() {
            override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) {
                if (context.message.endpoint.clientIdentifier() == clientId) {
                    try {
                        arm(context)
                    } catch (problem: Exception) {
                        fail(problem)
                        throw problem
                    }
                }
                next()
            }
        }
        private val inbound = Handler<DeliveryContext<Any>> { delivery ->
            try {
                observeHandoff(delivery)
            } catch (problem: Exception) {
                fail(problem)
            } finally {
                delivery.next()
            }
        }
        private val outbound = Handler<DeliveryContext<Any>> { delivery ->
            try {
                observeReply(delivery)
            } catch (problem: Exception) {
                fail(problem)
            } finally {
                delivery.next()
            }
        }

        fun run() {
            val writer = Thread.ofVirtual().name("takeover-control-writer").start { writeEvents() }
            var primary: Throwable? = null
            try {
                Application.handlerRegistry.register(MessageType.CONNECT, handler, HandlerPosition.LAST)
                emit("READY")
                val reader = Thread.ofVirtual().name("takeover-control-reader").start {
                    try {
                        val input = socket.getInputStream().bufferedReader(Charsets.UTF_8)
                        while (true) receive(JsonObject(readLine(input) ?: break))
                    } catch (problem: Exception) {
                        fail(problem)
                    } finally {
                        // Later shutdown may itself close the transport. That callback must not install a new hold.
                        releaseOnClose.set(true)
                        reporting.set(false)
                    }
                }
                reader.join()
                failure.get()?.let { throw IllegalStateException("Takeover child control failed", it) }
            } catch (problem: Throwable) {
                primary = problem
                throw problem
            } finally {
                releaseOnClose.set(true)
                reporting.set(false)
                val cleanup = mutableListOf<Throwable>()
                fun finish(action: () -> Unit) {
                    runCatching(action).onFailure { cleanup.add(it) }
                }
                finish {
                    gate.get()?.takeIf { it.closedAtMillis.get() != 0L }?.let {
                        release(it, notify = false).get(10, TimeUnit.SECONDS)
                    }
                }
                finish { Application.handlerRegistry.unregister(MessageType.CONNECT, handler) }
                finish {
                    gate.get()?.client?.vertx?.eventBus()?.let { bus ->
                        bus.removeInboundInterceptor(inbound)
                        bus.removeOutboundInterceptor(outbound)
                    }
                }
                writerStopping.set(true)
                finish {
                    writer.join(5_000)
                    check(!writer.isAlive) { "Takeover control writer did not stop" }
                }
                if (cleanup.isNotEmpty()) {
                    val problem = IllegalStateException("Takeover child cleanup failed", cleanup.first())
                    cleanup.drop(1).forEach(problem::addSuppressed)
                    if (primary != null) primary.addSuppressed(problem) else throw problem
                }
            }
        }

        private fun arm(context: ChainContext<ConnectMessage>) {
            val client = requireNotNull(Application.clientManager.getClient(clientId))
            check(client.endpoint === context.message.endpoint) { "The target runtime has another endpoint" }
            val owner = requireNotNull(client.sessionOwner)
            val current = CloseGate(client, owner, requireNotNull(Vertx.currentContext()))
            check(gate.compareAndSet(null, current)) { "The target close gate was already armed" }
            client.vertx.eventBus().addInboundInterceptor(inbound)
            client.vertx.eventBus().addOutboundInterceptor(outbound)
            client.endpoint.closeHandler {
                val closedAt = System.currentTimeMillis()
                if (!current.closedAtMillis.compareAndSet(0L, closedAt)) {
                    fail(IllegalStateException("The target native close callback ran more than once"))
                } else {
                    emit("CLOSED", current, JsonObject().put("closedAtMillis", closedAt))
                    if (releaseOnClose.get()) release(current, notify = false)
                }
            }
            emit("ARMED", current)
        }

        private fun observeHandoff(delivery: DeliveryContext<Any>) {
            val current = gate.get() ?: return
            val message = delivery.message()
            if (message.address() != EventBusAddress.sessionHandoffAddr(current.owner.nodeId, current.owner.nodeBootId) ||
                message.body() != clientId) return
            check(SessionOwnerHeaders.read(message.headers()) == current.owner) { "Handoff addressed another session owner" }
            val replyAddress = requireNotNull(message.replyAddress()) { "Handoff has no reply address" }
            check(current.replyAddress.compareAndSet(null, replyAddress) || current.replyAddress.get() == replyAddress) {
                "The target received another handoff request"
            }
            emit("HANDOFF", current, JsonObject().put("replyAddress", replyAddress))
        }

        private fun observeReply(delivery: DeliveryContext<Any>) {
            val current = gate.get() ?: return
            val replyAddress = current.replyAddress.get() ?: return
            val message = delivery.message()
            if (message.address() != replyAddress) return
            // Outbound messages have not been decoded; DeliveryContext exposes the original reply body.
            val body = delivery.body()
            check(body is Boolean) { "Expected Boolean handoff reply, got ${body?.javaClass?.name}" }
            val released = current.releaseAuthorized.get()
            emit("HANDOFF_REPLY", current, JsonObject().put("replyAddress", replyAddress)
                .put("body", body).put("releasedSnapshot", released))
            check(!body || released) { "Successful handoff reply preceded close acknowledgement release" }
        }

        private fun receive(command: JsonObject) {
            check(command.getString("nonce") == nonce) { "Control nonce does not match" }
            check(command.getString("command") == "RELEASE") { "Unknown takeover control command" }
            val current = requireNotNull(gate.get()) { "The target close gate is not armed" }
            check(SessionOwnerJson.decode(requireNotNull(command.getJsonObject("owner"))) == current.owner) {
                "Release addressed another session owner"
            }
            check(current.closedAtMillis.get() != 0L) { "Release cannot stand in for the native close callback" }
            release(current, notify = true)
        }

        private fun release(current: CloseGate, notify: Boolean): CompletableFuture<Unit> {
            current.context.runOnContext {
                try {
                    val closedAt = current.closedAtMillis.get()
                    check(closedAt != 0L) { "No native transport close has been observed" }
                    check(current.client.sessionOwner == current.owner) { "The captured runtime owner changed" }
                    if (current.releaseAuthorized.compareAndSet(false, true)) current.client.markTransportClosed(closedAt)
                    current.releaseFinished.complete(Unit)
                    if (notify) emit("RELEASED", current, JsonObject().put("closedAtMillis", closedAt))
                } catch (problem: Exception) {
                    current.releaseFinished.completeExceptionally(problem)
                    fail(problem)
                }
            }
            return current.releaseFinished
        }

        private fun emit(event: String, current: CloseGate? = null, details: JsonObject = JsonObject()) {
            val message = JsonObject().put("event", event).put("nonce", nonce).mergeIn(details)
            current?.let { message.put("owner", SessionOwnerJson.encode(it.owner)) }
            if (reporting.get() && !events.offer(message)) fail(IllegalStateException("Takeover control event capacity exhausted"))
        }

        private fun fail(problem: Throwable) {
            failure.compareAndSet(null, problem)
        }

        private fun writeEvents() {
            try {
                val output = socket.getOutputStream().bufferedWriter(Charsets.UTF_8)
                var failureReported = false
                while (!writerStopping.get() || events.isNotEmpty()) {
                    val problem = failure.get()
                    val message = if (problem != null && !failureReported) {
                        failureReported = true
                        JsonObject().put("event", "FAILED").put("nonce", nonce)
                            .put("reason", "${problem.javaClass.simpleName}: ${problem.message}")
                    } else events.poll(100, TimeUnit.MILLISECONDS) ?: continue
                    output.write(message.encode())
                    output.newLine()
                    output.flush()
                }
            } catch (problem: Exception) {
                // A parent EOF ends control reporting; writes racing that expected disconnect cannot be delivered.
                if (reporting.get()) failure.compareAndSet(null, problem)
                runCatching { socket.close() }.onFailure { if (it !== problem) problem.addSuppressed(it) }
            }
        }

        private fun readLine(input: BufferedReader): String? {
            val line = StringBuilder()
            while (true) {
                when (val character = input.read()) {
                    -1 -> { check(line.isEmpty()) { "Truncated takeover control command" }; return null }
                    '\n'.code -> return line.toString()
                    else -> {
                        check(line.length < 16_384) { "Takeover control command is too large" }
                        line.append(character.toChar())
                    }
                }
            }
        }
    }
}
