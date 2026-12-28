package com.wind.taiyi.common

import com.wind.taiyi.Application
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.utils.MetricsCollector
import com.wind.taiyi.utils.NoOpRateLimiter
import com.wind.taiyi.utils.awaitBlockingUnordered
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.mqtt.messages.codes.MqttDisconnectReasonCode
import io.vertx.core.Vertx
import io.vertx.core.Handler
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.messages.MqttDisconnectMessage
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.isActive
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class ClientRuntimeLifecycleTest {
    @Test
    fun `a full event queue closes the connection without creating unbounded senders and drains the active owner`() = withClient { _, client ->
        val callback = slot<Handler<Int>>()
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val closed = CompletableDeferred<Unit>()
        val nativeCloses = AtomicInteger()
        val handled = AtomicInteger()
        every { client.endpoint.publishAcknowledgeHandler(capture(callback)) } returns client.endpoint
        every { client.endpoint.close() } answers { nativeCloses.incrementAndGet(); Unit }
        client.setupClientHandlers()
        client.startEventProcessor { _, event ->
            if (event == ClientEvent.Close) {
                client.terminateOnce {
                    client.closeResources()
                    closed.complete(Unit)
                }
            } else {
                handled.incrementAndGet()
                awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                }
            }
        }
        try {
            callback.captured.handle(1)
            withTimeout(5_000) { entered.await() }
            repeat(MqttDefaults.CLIENT_CHANNEL_CAPACITY + 32) { callback.captured.handle(it + 2) }

            assertEquals(1, nativeCloses.get(), "Saturation must close the transport once")
            assertNull(withTimeoutOrNull(150) { closed.await(); true },
                "Final cleanup must wait for the active worker even when its await is cancellable")
            assertEquals(1, client.clientScope.coroutineContext.job.children.count(),
                "A full channel must not create coroutines waiting outside its capacity")
            assertFalse(closed.isCompleted, "Entered work still owns its physical completion")
            release.countDown()
            withTimeout(5_000) {
                closed.await()
                client.clientScope.coroutineContext.job.join()
            }
            assertEquals(1, handled.get(), "Queued events are discarded when the transport is closed")
            assertFalse(client.clientScope.isActive)
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `overflow discards a prefetched publication after the active acknowledgement finishes`() = withClient { _, client ->
        val publications = slot<Handler<MqttPublishMessage>>()
        val acknowledgements = slot<Handler<Int>>()
        val publicationEntered = CompletableDeferred<Unit>()
        val releasePublication = CompletableDeferred<Unit>()
        val acknowledgementEntered = CompletableDeferred<Unit>()
        val releaseAcknowledgement = CompletableDeferred<Unit>()
        val acknowledgementFinished = CompletableDeferred<Unit>()
        val closed = CompletableDeferred<Unit>()
        val carriedPublications = AtomicInteger()
        val nativeCloses = AtomicInteger()
        val cleanups = AtomicInteger()
        every { client.endpoint.publishHandler(capture(publications)) } returns client.endpoint
        every { client.endpoint.publishAcknowledgeHandler(capture(acknowledgements)) } returns client.endpoint
        every { client.endpoint.close() } answers { nativeCloses.incrementAndGet(); Unit }
        client.setupClientHandlers()
        client.startEventProcessor { _, event ->
            when (event) {
                is ClientEvent.Publish -> when (event.message.messageId()) {
                    1 -> {
                        publicationEntered.complete(Unit)
                        releasePublication.await()
                    }
                    99 -> carriedPublications.incrementAndGet()
                    else -> Unit
                }
                is ClientEvent.PubAck, is ClientEvent.OutboundAcknowledgements -> {
                    val includesSecond = when (event) {
                        is ClientEvent.PubAck -> event.messageId == 2
                        is ClientEvent.OutboundAcknowledgements -> event.events.any { it is ClientEvent.PubAck && it.messageId == 2 }
                        else -> false
                    }
                    if (includesSecond) {
                        acknowledgementEntered.complete(Unit)
                        releaseAcknowledgement.await()
                        acknowledgementFinished.complete(Unit)
                    }
                }
                ClientEvent.Close -> client.terminateOnce {
                    cleanups.incrementAndGet()
                    client.closeResources()
                    closed.complete(Unit)
                }
                else -> Unit
            }
        }
        try {
            publications.captured.handle(MqttPublishMessage.create(
                1, MqttQoS.AT_MOST_ONCE, false, false, "runtime/carry", Buffer.buffer("first")))
            withTimeout(5_000) { publicationEntered.await() }
            acknowledgements.captured.handle(1)
            acknowledgements.captured.handle(2)
            publications.captured.handle(MqttPublishMessage.create(
                99, MqttQoS.AT_MOST_ONCE, false, false, "runtime/carry", Buffer.buffer("discard")))
            releasePublication.complete(Unit)
            // ACK 2 is behind ACK 1 and ahead of PUBLISH 99. The actor may deliver
            // a leaf or its own aggregate; neither representation changes this order.
            withTimeout(5_000) { acknowledgementEntered.await() }

            repeat(MqttDefaults.CLIENT_CHANNEL_CAPACITY + 32) { acknowledgements.captured.handle(it + 3) }
            assertEquals(1, nativeCloses.get(), "Overflow must close the physical endpoint once")
            assertTrue(client.clientScope.isActive, "The current handler must retain its opportunity to finish")
            assertFalse(acknowledgementFinished.isCompleted)
            assertFalse(closed.isCompleted)
            releaseAcknowledgement.complete(Unit)
            withTimeout(5_000) {
                acknowledgementFinished.await()
                closed.await()
                client.clientScope.coroutineContext.job.join()
            }

            assertEquals(0, carriedPublications.get(), "Overflow must also discard work prefetched outside the channel")
            assertEquals(1, nativeCloses.get())
            assertEquals(1, cleanups.get())
            assertFalse(client.clientScope.isActive)
        } finally {
            releasePublication.complete(Unit)
            releaseAcknowledgement.complete(Unit)
        }
    }

    @Test
    fun `cancelled client cannot restart its event processor`() = withClient { _, client ->
        client.cancelScope()

        assertThrows(IllegalStateException::class.java) { client.startEventProcessor { _, _ -> } }
        assertFalse(client.clientScope.isActive, "A closed runtime must not be resurrected")
    }

    @Test
    fun `successful endpoint closure is performed once across repeated cleanup calls`() = withClient { _, client ->
        val closes = AtomicInteger()
        every { client.endpoint.close() } answers {
            closes.incrementAndGet()
            Unit
        }

        client.closeEndpoint()
        client.closeEndpoint()
        client.markTransportClosed()
        client.closeEndpoint()

        assertEquals(1, closes.get())
    }

    @Test
    fun `a transport close callback prevents another endpoint close request`() = withClient { _, client ->
        every { client.endpoint.close() } throws IllegalArgumentException("Endpoint close must not be repeated")

        client.markTransportClosed()
        client.closeEndpoint()
    }

    @Test
    fun `transport callback racing native close is treated as successful closure`() = withClient { _, client ->
        val closes = AtomicInteger()
        every { client.endpoint.close() } answers {
            closes.incrementAndGet()
            client.markTransportClosed()
            throw IllegalArgumentException("MQTT endpoint is closed")
        }

        client.closeEndpoint()
        client.closeEndpoint()

        assertEquals(1, closes.get())
    }

    @Test
    fun `protocol disconnect drain waits for its transport callback without repeating native close`() = withClient { _, client ->
        val disconnectCallback = slot<Handler<MqttDisconnectMessage>>()
        val nativeClosed = AtomicBoolean(false)
        val closeAttempts = AtomicInteger()
        val finalFlushes = AtomicInteger()
        val releaseTermination = CompletableDeferred<Unit>()
        every { client.endpoint.disconnectMessageHandler(capture(disconnectCallback)) } returns client.endpoint
        every { client.endpoint.close() } answers {
            closeAttempts.incrementAndGet()
            if (nativeClosed.get()) throw IllegalArgumentException("MQTT endpoint is closed")
            Unit
        }
        client.setupClientHandlers()
        client.startEventProcessor { _, event ->
            if (event is ClientEvent.Disconnect || event == ClientEvent.Close) {
                releaseTermination.await()
                client.terminateOnce {
                    finalFlushes.incrementAndGet()
                    client.closeResources()
                }
            }
        }

        // Native handleDisconnect closes synchronously after this callback. Its later
        // closeHandler callback has deliberately not run when deployment drain starts.
        disconnectCallback.captured.handle(mockk<MqttDisconnectMessage> {
            every { code() } returns MqttDisconnectReasonCode.NORMAL
            every { properties() } returns MqttProperties.NO_PROPERTIES
        })
        nativeClosed.set(true)
        withTimeout(5_000) {
            coroutineScope {
                val drain = async(start = CoroutineStart.UNDISPATCHED) {
                    client.terminateAndJoin { error("The active processor must own termination") }
                }
                try {
                    releaseTermination.complete(Unit)
                    assertNull(withTimeoutOrNull(150) { drain.await(); true },
                        "Receiving DISCONNECT cannot confirm the later physical socket close")
                    client.markTransportClosed()
                    drain.await()
                } finally {
                    releaseTermination.complete(Unit)
                    client.markTransportClosed()
                }
            }
        }

        assertEquals(1, finalFlushes.get())
        assertEquals(0, closeAttempts.get())
        assertTrue(client.isGracefulDisconnect)
        assertTrue(client.clientScope.coroutineContext.job.isCompleted)
    }

    @Test
    fun `transport closure can be marked while an endpoint close holds its transport monitor`() = withClient { _, client ->
        val transportMonitor = Any()
        val closeEntered = CountDownLatch(1)
        val releaseClose = CountDownLatch(1)
        val transportMarked = CountDownLatch(1)
        val executor = Executors.newFixedThreadPool(2)
        every { client.endpoint.close() } answers {
            synchronized(transportMonitor) {
                closeEntered.countDown()
                check(releaseClose.await(5, TimeUnit.SECONDS))
            }
        }
        try {
            val close = executor.submit { client.closeEndpoint() }
            assertTrue(closeEntered.await(5, TimeUnit.SECONDS))
            val callback = executor.submit {
                client.markTransportClosed()
                transportMarked.countDown()
            }

            assertTrue(transportMarked.await(1, TimeUnit.SECONDS), "Transport callbacks must not wait for an endpoint close monitor")
            releaseClose.countDown()
            close.get(5, TimeUnit.SECONDS)
            callback.get(5, TimeUnit.SECONDS)
        } finally {
            releaseClose.countDown()
            executor.shutdownNow()
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
        }
    }

    @Test
    fun `an endpoint close failure is reported and a later cleanup can retry`() = withClient { _, client ->
        val attempts = AtomicInteger()
        every { client.endpoint.close() } answers {
            if (attempts.incrementAndGet() == 1) throw IllegalStateException("transport failure")
            Unit
        }

        val failure = assertThrows(IllegalStateException::class.java) { client.closeEndpoint() }
        client.closeEndpoint()
        client.closeEndpoint()

        assertEquals("transport failure", failure.message)
        assertEquals(2, attempts.get())
    }

    @Test
    fun `unexpected event cancellation invokes final close once`() =
        assertProcessorExitTerminates(CancellationException("event processing cancelled"))

    @Test
    fun `unexpected event failure invokes final close once`() =
        assertProcessorExitTerminates(IllegalStateException("event processing failed"))

    @Test
    fun `normal close does not invoke a second termination from the processor finally`() =
        assertProcessorExitTerminates(null)

    @Test
    fun `clearSession releases connection aliases and subscription identifiers`() = withClient { _, client ->
        client.addAliasTopic(1, "sensor/temperature")
        client.addSubscriptionId("sensor/#", 7)

        client.clearSession()

        assertNull(client.getAliasTopic(1))
        assertNull(client.getSubscriptionId("sensor/#"))
    }

    @Test
    fun `duplicate termination waits for the first cleanup to finish`() = withClient { _, client ->
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val executions = AtomicInteger()
        withTimeout(5_000) {
            coroutineScope {
                val first = async(start = CoroutineStart.UNDISPATCHED) {
                    client.terminateOnce {
                        executions.incrementAndGet()
                        entered.complete(Unit)
                        release.await()
                    }
                }
                try {
                    entered.await()
                    val duplicate = async(start = CoroutineStart.UNDISPATCHED) {
                        client.terminateOnce { executions.incrementAndGet() }
                    }
                    assertFalse(duplicate.isCompleted, "A duplicate must await the actual cleanup completion")
                    release.complete(Unit)
                    first.await()
                    duplicate.await()
                    assertEquals(1, executions.get())
                } finally {
                    release.complete(Unit)
                }
            }
        }
    }

    @Test
    fun `concurrent termination callers share failure and a later explicit attempt can retry`() = withClient { _, client ->
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val executions = AtomicInteger()
        withTimeout(5_000) {
            coroutineScope {
                val first = async(start = CoroutineStart.UNDISPATCHED) {
                    runCatching {
                        client.terminateOnce {
                            executions.incrementAndGet()
                            entered.complete(Unit)
                            release.await()
                            throw IllegalStateException("flush failed")
                        }
                    }
                }
                try {
                    entered.await()
                    val duplicate = async(start = CoroutineStart.UNDISPATCHED) {
                        runCatching { client.terminateOnce { executions.incrementAndGet() } }
                    }
                    assertFalse(duplicate.isCompleted)
                    release.complete(Unit)
                    assertEquals("flush failed", first.await().exceptionOrNull()?.message)
                    assertEquals("flush failed", duplicate.await().exceptionOrNull()?.message)
                    assertTrue(runCatching { client.terminateOnce { executions.incrementAndGet() } }.isSuccess)
                    assertEquals(2, executions.get())
                    client.terminateOnce { error("Successful termination must not be repeated") }
                } finally {
                    release.complete(Unit)
                }
            }
        }
    }

    @Test
    fun `replacement of a pending client closes resources without persisting an unaccepted session`() = withClient { _, client ->
        val endpointClosed = AtomicBoolean(false)
        val fallbacks = AtomicInteger()
        every { client.endpoint.close() } answers {
            endpointClosed.set(true)
            client.markTransportClosed()
        }

        client.finishBeforeReplacement { fallbacks.incrementAndGet() }

        assertTrue(endpointClosed.get())
        assertFalse(client.clientScope.isActive)
        assertEquals(0, fallbacks.get())
    }

    @Test
    fun `replacement waits for close to pass through the active event processor`() = withClient { _, client ->
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val fallbacks = AtomicInteger()
        client.startEventProcessor { _, event ->
            if (event == ClientEvent.Close) {
                client.terminateOnce {
                    entered.complete(Unit)
                    release.await()
                    client.closeResources()
                }
            }
        }
        withTimeout(5_000) {
            coroutineScope {
                val replacement = async(start = CoroutineStart.UNDISPATCHED) {
                    client.finishBeforeReplacement { fallbacks.incrementAndGet() }
                }
                try {
                    entered.await()
                    assertFalse(replacement.isCompleted)
                    release.complete(Unit)
                    replacement.await()
                    assertEquals(0, fallbacks.get())
                } finally {
                    release.complete(Unit)
                }
            }
        }
    }

    @Test
    fun `cancelling replacement wait leaves the active final flush running`() = withClient { _, client ->
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val completed = CompletableDeferred<Unit>()
        client.startEventProcessor { _, event ->
            if (event == ClientEvent.Close) {
                client.terminateOnce {
                    entered.complete(Unit)
                    release.await()
                    client.closeResources()
                    completed.complete(Unit)
                }
            }
        }
        withTimeout(5_000) {
            coroutineScope {
                val replacement = async(start = CoroutineStart.UNDISPATCHED) {
                    client.finishBeforeReplacement { error("The event processor must own termination") }
                }
                try {
                    entered.await()
                    replacement.cancel()
                    replacement.join()
                    assertTrue(replacement.isCancelled)
                    assertFalse(completed.isCompleted)
                    release.complete(Unit)
                    completed.await()
                } finally {
                    release.complete(Unit)
                }
            }
        }
    }

    @Test
    fun `replacement falls back after explicit resource closure stops the processor`() = withClient { _, client ->
        val processing = CompletableDeferred<Unit>()
        val fallbacks = AtomicInteger()
        val acknowledgement = slot<Handler<Int>>()
        every { client.endpoint.publishAcknowledgeHandler(capture(acknowledgement)) } returns client.endpoint
        client.setupClientHandlers()
        client.startEventProcessor { _, _ ->
            client.closeResources()
            processing.complete(Unit)
            throw IllegalStateException("event processor failed")
        }
        acknowledgement.captured.handle(1)

        withTimeout(5_000) {
            processing.await()
            client.finishBeforeReplacement {
                client.terminateOnce {
                    fallbacks.incrementAndGet()
                    client.closeResources()
                }
            }
        }

        assertEquals(1, fallbacks.get())
        assertFalse(client.clientScope.isActive)
    }

    @Test
    fun `cancelling replacement wait leaves fallback termination running after the old scope closed`() = withClient { _, client ->
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val completed = CompletableDeferred<Unit>()
        client.startEventProcessor { _, _ -> }
        client.closeResources()
        withTimeout(5_000) {
            coroutineScope {
                val replacement = async(start = CoroutineStart.UNDISPATCHED) {
                    client.finishBeforeReplacement {
                        client.terminateOnce {
                            entered.complete(Unit)
                            release.await()
                            completed.complete(Unit)
                        }
                    }
                }
                try {
                    entered.await()
                    replacement.cancel()
                    replacement.join()
                    assertTrue(replacement.isCancelled)
                    assertFalse(completed.isCompleted)
                    release.complete(Unit)
                    completed.await()
                } finally {
                    release.complete(Unit)
                }
            }
        }
    }

    @Test
    fun `deployment drain joins connection coroutines even if its caller is cancelled`() = withClient { _, client ->
        val finalizerEntered = CompletableDeferred<Unit>()
        val releaseFinalizer = CompletableDeferred<Unit>()
        client.clientScope.launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                awaitCancellation()
            } finally {
                withContext(NonCancellable) {
                    finalizerEntered.complete(Unit)
                    releaseFinalizer.await()
                }
            }
        }
        client.startEventProcessor { _, event ->
            if (event == ClientEvent.Close) client.terminateOnce { client.closeResources() }
        }

        withTimeout(5_000) {
            coroutineScope {
                val drain = async(start = CoroutineStart.UNDISPATCHED) {
                    client.terminateAndJoin { error("The active processor must own termination") }
                }
                try {
                    finalizerEntered.await()
                    drain.cancel()
                    assertFalse(drain.isCompleted, "Drain must join connection finalizers before returning")
                    assertFalse(client.clientScope.coroutineContext.job.isCompleted)
                    releaseFinalizer.complete(Unit)
                    drain.join()
                    assertTrue(client.clientScope.coroutineContext.job.isCompleted)
                } finally {
                    releaseFinalizer.complete(Unit)
                }
            }
        }
    }

    @Test
    fun `deployment drain joins connection coroutines before returning a termination failure`() = withClient { _, client ->
        val finalizerEntered = CompletableDeferred<Unit>()
        val releaseFinalizer = CompletableDeferred<Unit>()
        client.clientScope.launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                awaitCancellation()
            } finally {
                withContext(NonCancellable) {
                    finalizerEntered.complete(Unit)
                    releaseFinalizer.await()
                }
            }
        }
        client.startEventProcessor { _, event ->
            if (event == ClientEvent.Close) {
                client.terminateOnce {
                    try {
                        throw IllegalStateException("final flush failed")
                    } finally {
                        client.closeResources()
                    }
                }
            }
        }

        withTimeout(5_000) {
            coroutineScope {
                val drain = async(start = CoroutineStart.UNDISPATCHED) {
                    runCatching { client.terminateAndJoin { error("The active processor must own termination") } }
                }
                try {
                    finalizerEntered.await()
                    assertFalse(drain.isCompleted)
                    releaseFinalizer.complete(Unit)
                    assertEquals("final flush failed", drain.await().exceptionOrNull()?.message)
                    assertTrue(client.clientScope.coroutineContext.job.isCompleted)
                } finally {
                    releaseFinalizer.complete(Unit)
                }
            }
        }
    }

    @Test
    fun `active deployment drain reports a persistent endpoint close failure after completing final cleanup`() = withClient { _, client ->
        val finalFlushes = AtomicInteger()
        every { client.endpoint.close() } throws IllegalStateException("endpoint close failed")
        client.startEventProcessor { _, event ->
            if (event == ClientEvent.Close) {
                client.terminateOnce {
                    finalFlushes.incrementAndGet()
                    client.closeResources()
                }
            }
        }

        val result = withTimeout(5_000) {
            runCatching { client.terminateAndJoin { error("The active processor must own termination") } }
        }

        assertEquals(1, finalFlushes.get())
        assertTrue(client.clientScope.coroutineContext.job.isCompleted)
        assertTrue(result.isFailure, "A drain must report an endpoint that still failed to close")
        assertEquals("endpoint close failed", result.exceptionOrNull()?.message)
    }

    @Test
    fun `bulk active drain completes every final flush before reporting an endpoint close failure`() = withClient { vertx, client ->
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        manager.addClient(client)
        val healthy = manager.createClient(endpoint("healthy"), vertx)
        every { healthy.endpoint.close() } answers { healthy.markTransportClosed() }
        val selected = listOf(client, healthy)
        val finalFlushes = AtomicInteger()
        every { client.endpoint.close() } throws IllegalStateException("endpoint close failed")
        selected.forEach { candidate ->
            candidate.startEventProcessor { _, event ->
                if (event == ClientEvent.Close) {
                    candidate.terminateOnce {
                        finalFlushes.incrementAndGet()
                        candidate.closeResources()
                    }
                }
            }
        }
        try {
            val result = withTimeout(5_000) {
                runCatching {
                    manager.closeClients(selected) { error("The active processors must own termination") }
                }
            }

            assertEquals(2, finalFlushes.get())
            assertEquals(0, manager.getActiveClientCount())
            selected.forEach { assertTrue(it.clientScope.coroutineContext.job.isCompleted) }
            assertTrue(result.isFailure, "Bulk drain must preserve an unrecovered endpoint close failure")
            assertTrue(generateSequence(result.exceptionOrNull()) { it.cause }.any { it.message == "endpoint close failed" })
        } finally {
            selected.forEach { it.closeResources() }
        }
    }

    @Test
    fun `client drain waits for pending session preparation before closing or removing its runtime`() = withClient { _, client ->
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        manager.addClient(client)
        val preparing = CompletableDeferred<Unit>()
        val releasePreparation = CompletableDeferred<Unit>()
        val endpointClosed = CompletableDeferred<Unit>()
        every { client.endpoint.close() } answers {
            client.markTransportClosed()
            endpointClosed.complete(Unit)
            Unit
        }
        withTimeout(5_000) {
            coroutineScope {
                val preparation = async(start = CoroutineStart.UNDISPATCHED) {
                    manager.withSessionPreparation(client.clientId) {
                        preparing.complete(Unit)
                        releasePreparation.await()
                    }
                }
                preparing.await()
                val drain = async(start = CoroutineStart.UNDISPATCHED) {
                    manager.closeClients(listOf(client)) { error("A pending client has no accepted session") }
                }
                try {
                    assertFalse(endpointClosed.isCompleted, "An entered activation still owns this runtime")
                    assertSame(client, manager.getClient(client.clientId))
                    assertFalse(drain.isCompleted, "Drain must wait for the physical preparation boundary")
                    releasePreparation.complete(Unit)
                    preparation.await()
                    drain.await()
                    endpointClosed.await()
                    assertNull(manager.getClient(client.clientId))
                    assertTrue(client.clientScope.coroutineContext.job.isCompleted)
                } finally {
                    releasePreparation.complete(Unit)
                }
            }
        }
    }

    @Test
    fun `client drain tries every selected instance and preserves replacements when endpoint closes fail`() = runBlocking {
        val vertx = Vertx.vertx()
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val failed = List(2) { index -> manager.createClient(endpoint("failed-$index"), vertx) }
        failed.forEachIndexed { index, client ->
            every { client.endpoint.close() } throws IllegalStateException("close failed $index")
        }
        val healthy = manager.createClient(endpoint("healthy"), vertx)
        val displaced = manager.createClient(endpoint("replaced"), vertx)
        every { healthy.endpoint.close() } answers { healthy.markTransportClosed() }
        every { displaced.endpoint.close() } answers { displaced.markTransportClosed() }
        val replacement = manager.createClient(endpoint("replaced"), vertx)
        val selected = failed + healthy + displaced
        try {
            val result = runCatching {
                manager.closeClients(selected) { error("Pending clients have no accepted sessions") }
            }

            val failure = requireNotNull(result.exceptionOrNull())
            val failureChain = generateSequence(failure) { it.cause }.toList()
            assertEquals("Failed to close MQTT clients", failure.message)
            assertTrue(failureChain.any { it.message == "close failed 0" })
            assertEquals(listOf("close failed 1"), failureChain.flatMap { it.suppressed.toList() }.map { it.message })
            assertSame(replacement, manager.getClient("replaced"))
            assertEquals(1, manager.getActiveClientCount())
            assertTrue(replacement.clientScope.isActive)
            selected.forEach { assertTrue(it.clientScope.coroutineContext.job.isCompleted) }
        } finally {
            selected.forEach { it.closeResources() }
            replacement.closeResources()
            vertx.close().coAwait()
        }
    }

    @Test
    fun `connection metrics are released once to the collector that registered them`() = withClient { _, client ->
        val previous = Application.metricsCollector
        val originalRegistry = SimpleMeterRegistry()
        val replacementRegistry = SimpleMeterRegistry()
        val originalCollector = MetricsCollector(originalRegistry)
        val replacementCollector = MetricsCollector(replacementRegistry)
        try {
            Application.metricsCollector = originalCollector
            client.markConnectionMetricActive()
            client.markConnectionMetricActive()
            assertEquals(1.0, originalRegistry.get("mqtt.connections.active").gauge().value())

            Application.metricsCollector = replacementCollector
            client.closeResources()
            client.closeResources()
            client.releaseConnectionMetric()
            client.markConnectionMetricActive()

            assertEquals(0.0, originalRegistry.get("mqtt.connections.active").gauge().value())
            assertEquals(0.0, replacementRegistry.get("mqtt.connections.active").gauge().value())
            assertEquals(1.0, originalRegistry.get("mqtt.connections.total").counter().count())
            assertEquals(0.0, replacementRegistry.get("mqtt.connections.total").counter().count())
        } finally {
            Application.metricsCollector = previous
            java.lang.ref.Reference.reachabilityFence(originalCollector)
            java.lang.ref.Reference.reachabilityFence(replacementCollector)
            originalRegistry.close()
            replacementRegistry.close()
        }
    }

    @Test
    fun `concurrent client replacements close every displaced endpoint`() = runBlocking {
        val vertx = Vertx.vertx()
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val constructorsEntered = CountDownLatch(2)
        val releaseConstructors = CountDownLatch(1)
        val executor = Executors.newFixedThreadPool(2)
        val endpointClosed = List(2) { AtomicBoolean(false) }
        val endpoints = List(2) { index ->
            endpoint().also { candidate ->
                // Only MQTT 5 carries a CONNECT Session Expiry property. Hold both
                // constructors at that read to exercise the concurrent registration.
                every { candidate.protocolVersion() } returns 5
                val entered = AtomicBoolean(false)
                every { candidate.connectProperties() } answers {
                    if (entered.compareAndSet(false, true)) {
                        constructorsEntered.countDown()
                        check(releaseConstructors.await(5, TimeUnit.SECONDS))
                    }
                    MqttProperties()
                }
                every { candidate.close() } answers { endpointClosed[index].set(true) }
            }
        }
        val clients = mutableListOf<MqttClient>()
        try {
            val pending = endpoints.map { endpoint -> executor.submit<MqttClient> { manager.createClient(endpoint, vertx) } }
            assertTrue(constructorsEntered.await(5, TimeUnit.SECONDS))
            releaseConstructors.countDown()
            clients.addAll(pending.map { it.get(5, TimeUnit.SECONDS) })

            assertEquals(1, endpointClosed.count { it.get() }, "Every displaced connection must be closed")
            val current = requireNotNull(manager.getClient("runtime-client"))
            assertFalse(endpointClosed[endpoints.indexOf(current.endpoint)].get())
            assertEquals(1, manager.getActiveClientCount())
        } finally {
            releaseConstructors.countDown()
            executor.shutdownNow()
            clients.forEach { it.closeResources() }
            manager.getClients().forEach { it.closeResources() }
            vertx.close().coAwait()
        }
    }

    @Test
    fun `a failed old endpoint close leaves its replacement registered and releases the old runtime`() = runBlocking {
        val vertx = Vertx.vertx()
        val manager = ClientManager(MqttServerConfig.fromJson(JsonObject()))
        val oldEndpoint = endpoint()
        val original = manager.createClient(oldEndpoint, vertx)
        every { oldEndpoint.close() } throws IllegalStateException("transport close failed")
        try {
            val replacement = manager.createClient(endpoint(), vertx)

            assertSame(replacement, manager.getClient("runtime-client"))
            assertFalse(original.clientScope.isActive)
            assertTrue(replacement.clientScope.isActive)
        } finally {
            original.closeResources()
            manager.getClients().forEach { it.closeResources() }
            vertx.close().coAwait()
        }
    }

    private fun assertProcessorExitTerminates(failure: Exception?) = withClient { _, client ->
        val completed = CompletableDeferred<Unit>()
        val closes = AtomicInteger()
        val acknowledgement = slot<Handler<Int>>()
        val closed = slot<Handler<Void>>()
        every { client.endpoint.publishAcknowledgeHandler(capture(acknowledgement)) } returns client.endpoint
        every { client.endpoint.closeHandler(capture(closed)) } returns client.endpoint
        client.setupClientHandlers()
        client.startEventProcessor { _, event ->
            if (event == ClientEvent.Close) {
                closes.incrementAndGet()
                client.terminateOnce {
                    client.closeResources()
                    completed.complete(Unit)
                }
            } else {
                throw requireNotNull(failure)
            }
        }

        if (failure == null) closed.captured.handle(null) else acknowledgement.captured.handle(1)
        withTimeout(5_000) { completed.await() }
        client.terminateOnce { error("The close callback must have completed termination") }

        assertEquals(1, closes.get())
        assertFalse(client.clientScope.isActive)
    }

    private fun withClient(test: suspend (Vertx, MqttClient) -> Unit) = runBlocking {
        val vertx = Vertx.vertx()
        val client = MqttClient(endpoint(), vertx, NoOpRateLimiter())
        every { client.endpoint.close() } answers { client.markTransportClosed() }
        try {
            test(vertx, client)
        } finally {
            client.closeResources()
            vertx.close().coAwait()
        }
    }

    private fun endpoint(clientId: String = "runtime-client"): MqttEndpoint {
        val endpoint = mockk<MqttEndpoint>(relaxed = true)
        every { endpoint.clientIdentifier() } returns clientId
        every { endpoint.protocolVersion() } returns 4
        every { endpoint.isCleanSession } returns false
        every { endpoint.connectProperties() } returns MqttProperties()
        return endpoint
    }
}
