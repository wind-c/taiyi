package com.wind.taiyi.common

import com.wind.taiyi.utils.NoOpRateLimiter
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

class MqttTransportCloseTest {
    @Test
    fun `the native TCP close callback records its time before a blocked final flush completes`(): Unit = runBlocking {
        val vertx = Vertx.vertx()
        val accepted = CompletableDeferred<MqttClient>()
        val flushing = CompletableDeferred<Unit>()
        val releaseFlush = CompletableDeferred<Unit>()
        var client: MqttClient? = null
        try {
            val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
            server.endpointHandler { endpoint ->
                val current = MqttClient(endpoint, vertx, NoOpRateLimiter())
                client = current
                current.setupClientHandlers()
                current.startEventProcessor { _, event ->
                    if (event == ClientEvent.Close) current.terminateOnce {
                        flushing.complete(Unit)
                        releaseFlush.await()
                        current.closeResources()
                    }
                }
                endpoint.accept(false)
                accepted.complete(current)
            }.listen().coAwait()
            val socket = vertx.createNetClient().connect(server.actualPort(), "127.0.0.1").coAwait()
            val payload = Buffer.buffer().appendShort(11).appendString("close-latch")
            socket.write(Buffer.buffer().appendByte(0x10).appendByte((10 + payload.length()).toByte())
                .appendShort(4).appendString("MQTT").appendByte(4).appendByte(0).appendShort(30)
                .appendBuffer(payload)).coAwait()
            val current = withTimeout(5_000) { accepted.await() }

            val closingAt = System.currentTimeMillis()
            socket.close().coAwait()
            val closedAt = withTimeout(5_000) { current.awaitTransportClosed() }
            assertTrue(closedAt in closingAt..System.currentTimeMillis(),
                "The actual close instant belongs to the transport callback, before final persistence")
            withTimeout(5_000) { flushing.await() }
            val handoff = async {
                current.finishBeforeReplacement { error("The event processor owns the final flush") }
            }
            try {
                assertNull(withTimeoutOrNull(150) { handoff.await(); true },
                    "A closed transport must still wait for the final session flush")
                releaseFlush.complete(Unit)
                withTimeout(5_000) { handoff.await() }
                assertEquals(closedAt, current.awaitTransportClosed(),
                    "Completing the final flush must not move the recorded close instant")
            } finally {
                releaseFlush.complete(Unit)
                withTimeout(5_000) { handoff.await() }
            }
        } finally {
            releaseFlush.complete(Unit)
            client?.closeResources()
            vertx.close().coAwait()
        }
    }

    @ParameterizedTest(name = "management drain={0}")
    @ValueSource(booleans = [false, true])
    fun `handoff waits for the actual transport close acknowledgement after the final flush`(management: Boolean): Unit =
        runCloseAcknowledgement(management)

    @ParameterizedTest(name = "native already closed management={0}")
    @ValueSource(booleans = [false, true])
    fun `handoff waits for the withheld transport acknowledgement when the peer already closed the native endpoint`(management: Boolean): Unit =
        runCloseAcknowledgement(management, peerClosesFirst = true)

    private fun runCloseAcknowledgement(management: Boolean, peerClosesFirst: Boolean = false): Unit = runBlocking {
        val vertx = Vertx.vertx()
        val accepted = CompletableDeferred<MqttClient>()
        val observedClose = CompletableDeferred<Unit>()
        val finalFlush = CompletableDeferred<Unit>()
        val peerClosed = CompletableDeferred<Unit>()
        var client: MqttClient? = null
        try {
            val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
            server.endpointHandler { endpoint ->
                val current = MqttClient(endpoint, vertx, NoOpRateLimiter())
                client = current
                current.setupClientHandlers()
                // Hold only the public transport acknowledgement. The real TCP close still
                // runs, so a completed flush or close() return cannot stand in for this signal.
                endpoint.closeHandler { observedClose.complete(Unit) }
                current.startEventProcessor { _, event ->
                    if (event == ClientEvent.Close) current.terminateOnce {
                        finalFlush.complete(Unit)
                        current.closeResources()
                    }
                }
                endpoint.accept(false)
                accepted.complete(current)
            }.listen().coAwait()
            val socket = vertx.createNetClient().connect(server.actualPort(), "127.0.0.1").coAwait()
            socket.closeHandler { peerClosed.complete(Unit) }
            val payload = Buffer.buffer().appendShort(11).appendString("close-latch")
            socket.write(Buffer.buffer().appendByte(0x10).appendByte((10 + payload.length()).toByte())
                .appendShort(4).appendString("MQTT").appendByte(4).appendByte(0).appendShort(30)
                .appendBuffer(payload)).coAwait()
            val current = withTimeout(5_000) { accepted.await() }

            if (peerClosesFirst) {
                socket.close().coAwait()
                withTimeout(5_000) { observedClose.await(); peerClosed.await() }
            }

            val handoff = async {
                if (management) current.terminateAndJoin { error("The event processor owns the final flush") }
                else current.finishBeforeReplacement { error("The event processor owns the final flush") }
            }
            try {
                withTimeout(5_000) { finalFlush.await(); observedClose.await(); peerClosed.await() }
                assertNull(withTimeoutOrNull(150) { handoff.await(); true },
                    "Replacement and management success must wait for the exact close acknowledgement")

                current.markTransportClosed()
                withTimeout(5_000) { handoff.await() }
                assertTrue(current.clientScope.coroutineContext[kotlinx.coroutines.Job]?.isCompleted == true)
            } finally {
                current.markTransportClosed()
                withTimeout(5_000) { handoff.await() }
            }
        } finally {
            client?.closeResources()
            vertx.close().coAwait()
        }
    }
}
