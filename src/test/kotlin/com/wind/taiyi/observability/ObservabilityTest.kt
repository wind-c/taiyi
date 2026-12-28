package com.wind.taiyi.observability

import com.wind.taiyi.config.MetricsConfig
import com.wind.taiyi.config.TracingConfig
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.ruleengine.ConnectorFactory
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.mockk.every
import io.mockk.mockk
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.common.CompletableResultCode
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.export.SpanExporter
import io.vertx.core.Context
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.micrometer.Label
import io.vertx.micrometer.MicrometerMetricsOptions
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.apache.camel.CamelContext
import org.apache.camel.impl.DefaultCamelContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.net.ServerSocket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class ObservabilityTest {
    @Test
    fun `applyOptions uses bounded labels and disables blocking embedded prometheus server`() {
        val options = VertxOptions()
        val metrics = MetricsConfig.fromJson(
            io.vertx.core.json.JsonObject()
                .put("enabled", true)
                .put("port", 9090)
                .put("path", "/metrics")
                .put("tags", io.vertx.core.json.JsonObject().put("application", "taiyi-test"))
        )
        val tracing = TracingConfig.fromJson(io.vertx.core.json.JsonObject().put("enabled", false))

        Observability.applyOptions(options, metrics, tracing)

        val micrometer = options.metricsOptions as? MicrometerMetricsOptions
        assertNotNull(micrometer)
        assertFalse(micrometer!!.isJvmMetricsEnabled, "JVM meters must be bound in initMetrics after commonTags")
        val labels = micrometer.labels
        assertFalse(Label.EB_ADDRESS in labels, "Unbounded EventBus reply addresses must not be indexed as Prometheus labels")
        assertFalse(Label.HTTP_PATH in labels, "Unbounded raw HTTP paths must not be indexed as Prometheus labels")
        assertFalse(Label.REMOTE in labels, "Unbounded remote ephemeral ports must not be indexed as Prometheus labels")
        assertFalse(Label.LOCAL in labels, "Local socket addresses must not be indexed as Prometheus labels")
        assertTrue(Label.HTTP_METHOD in labels)
        assertTrue(Label.HTTP_CODE in labels)
        assertTrue(micrometer.prometheusOptions.isEnabled)
        assertFalse(
            micrometer.prometheusOptions.isStartEmbeddedServer,
            "Prometheus embedded server blocks the Vert.x event loop during scrape and must remain disabled"
        )
    }

    @Test
    fun `prometheus server scrapes metrics off the event loop and honors name filter`() = runBlocking {
        val port = ServerSocket(0).use { it.localPort }
        val options = VertxOptions()
        val metrics = MetricsConfig.fromJson(
            io.vertx.core.json.JsonObject()
                .put("enabled", true)
                .put("port", port)
                .put("path", "/metrics")
        )
        val tracing = TracingConfig.fromJson(io.vertx.core.json.JsonObject().put("enabled", false))
        Observability.applyOptions(options, metrics, tracing)
        val vertx = Vertx.vertx(options)
        val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build()
        var handle: ObservabilityHandle? = null
        try {
            val registry = requireNotNull(Observability.initMetrics(metrics)) { "MeterRegistry must be initialized" }
            val scrapedOnEventLoop = AtomicBoolean(true)
            Gauge.builder("taiyi.scrape.probe") {
                scrapedOnEventLoop.set(Context.isOnEventLoopThread())
                42.0
            }.register(registry)
            Gauge.builder("taiyi.scrape.other") { 7.0 }.register(registry)

            val server = requireNotNull(Observability.startPrometheusServer(vertx, metrics, registry)) {
                "Prometheus scrape server must start when enabled"
            }
            handle = ObservabilityHandle(null, registry, server)

            val full = http.send(
                HttpRequest.newBuilder(URI("http://127.0.0.1:$port/metrics")).timeout(Duration.ofSeconds(3)).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            )
            assertEquals(200, full.statusCode())
            assertFalse(scrapedOnEventLoop.get(), "Prometheus scrape must not run on a Vert.x event-loop thread")
            assertTrue("taiyi_scrape_probe 42.0" in full.body(), full.body())
            assertTrue("taiyi_scrape_other 7.0" in full.body(), full.body())

            val filtered = http.send(
                HttpRequest.newBuilder(URI("http://127.0.0.1:$port/metrics?name[]=taiyi_scrape_probe"))
                    .timeout(Duration.ofSeconds(3)).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            )
            assertEquals(200, filtered.statusCode())
            assertTrue("taiyi_scrape_probe 42.0" in filtered.body(), filtered.body())
            assertFalse("taiyi_scrape_other" in filtered.body(), filtered.body())

            val notFound = http.send(
                HttpRequest.newBuilder(URI("http://127.0.0.1:$port/other")).timeout(Duration.ofSeconds(3)).GET().build(),
                HttpResponse.BodyHandlers.ofString()
            )
            assertEquals(404, notFound.statusCode())

            val wrongMethod = http.send(
                HttpRequest.newBuilder(URI("http://127.0.0.1:$port/metrics"))
                    .timeout(Duration.ofSeconds(3))
                    .POST(HttpRequest.BodyPublishers.noBody())
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            )
            assertEquals(405, wrongMethod.statusCode())
        } finally {
            runCatching { handle?.closeServers() }
            runCatching { vertx.close().coAwait() }
            runCatching { handle?.shutdown() }
        }
    }

    @Test
    fun `shutdown waits for sdk exporter and closes registry when exporter fails`() {
        val exporter = mockk<SpanExporter>()
        val exporterShutdown = CompletableResultCode()
        val shutdownEntered = CountDownLatch(1)
        every { exporter.export(any()) } returns CompletableResultCode.ofSuccess()
        every { exporter.flush() } returns CompletableResultCode.ofSuccess()
        every { exporter.shutdown() } answers {
            shutdownEntered.countDown()
            exporterShutdown
        }
        val tracerProvider = SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(exporter))
            .build()
        val sdk = OpenTelemetrySdk.builder().setTracerProvider(tracerProvider).build()
        val registry = SimpleMeterRegistry()
        val handle = ObservabilityHandle(sdk, registry)
        val executor = Executors.newSingleThreadExecutor()
        try {
            val shuttingDown = executor.submit { handle.shutdown() }
            assertTrue(shutdownEntered.await(5, TimeUnit.SECONDS))

            assertThrows(TimeoutException::class.java) { shuttingDown.get(200, TimeUnit.MILLISECONDS) }
            assertFalse(registry.isClosed)
            exporterShutdown.fail()

            val failure = assertThrows(ExecutionException::class.java) {
                shuttingDown.get(5, TimeUnit.SECONDS)
            }
            assertTrue(failure.cause is IllegalStateException)
            assertTrue(registry.isClosed, "A failed tracer shutdown must not skip MeterRegistry.close")
        } finally {
            exporterShutdown.fail()
            executor.shutdownNow()
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
            sdk.close()
            registry.close()
        }
    }

    @Test
    fun `shutdown times out bounded when exporter hangs and still closes meterRegistry`() {
        val exporter = mockk<SpanExporter>()
        val hungShutdown = CompletableResultCode()
        every { exporter.export(any()) } returns CompletableResultCode.ofSuccess()
        every { exporter.flush() } returns CompletableResultCode.ofSuccess()
        every { exporter.shutdown() } returns hungShutdown

        val tracerProvider = SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(exporter))
            .build()
        val sdk = OpenTelemetrySdk.builder().setTracerProvider(tracerProvider).build()
        val registry = SimpleMeterRegistry()
        val handle = ObservabilityHandle(sdk, registry, shutdownTimeoutMs = 150L)

        try {
            val startNanos = System.nanoTime()
            val ex = assertThrows(IllegalStateException::class.java) { handle.shutdown() }
            val elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)
            assertTrue(elapsedMs < 3_000L, "Shutdown should time out promptly within configured bound, took ${elapsedMs}ms")
            assertTrue(
                ex.cause?.message?.contains("Timed out waiting for tracer shutdown") == true,
                "Expected timeout cause, got: ${ex.cause}"
            )
            assertTrue(registry.isClosed, "MeterRegistry must still be closed when tracer shutdown times out")
        } finally {
            hungShutdown.succeed()
            sdk.close()
            registry.close()
        }
    }

    @Test
    fun `bindRuntimeMetrics exposes eventloop delay worker queue ignite listeners and connector health`() = runBlocking {
        val vertx = Vertx.vertx()
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 1)
        val registry = SimpleMeterRegistry()
        val activeListeners = AtomicInteger(2)
        val activeCursors = AtomicInteger(2)
        val storage = mockk<StorageManager>(relaxed = true)
        every { storage.activeAsyncListenerCount() } answers { activeListeners.get() }
        every { storage.activeAsyncCursorCount() } answers { activeCursors.get() }

        val camelContext: CamelContext = DefaultCamelContext()
        val connId = "obs-health-test-connector"
        var monitorTimerId: Long? = null
        try {
            monitorTimerId = Observability.bindRuntimeMetrics(
                vertx = vertx,
                registry = registry,
                storageManager = storage,
                eventLoopSampleIntervalMs = 50L
            )
            delay(200L)

            val delayTimer = registry.find("taiyi.vertx.eventloop.delay").timer()
            assertNotNull(delayTimer, "Event-loop delay timer must be registered")
            assertTrue(delayTimer!!.count() >= 1L, "Event-loop delay timer should record periodic samples")
            assertNotNull(registry.find("taiyi.vertx.eventloop.delay.last.ms").gauge())

            // Verify Ignite listener/cursor gauges reflect storage state
            assertEquals(2.0, registry.find("taiyi.ignite.listeners.active").gauge()?.value())
            assertEquals(2.0, registry.find("taiyi.ignite.cursors.active").gauge()?.value())
            activeListeners.set(0)
            activeCursors.set(0)
            assertEquals(0.0, registry.find("taiyi.ignite.listeners.active").gauge()?.value())
            assertEquals(0.0, registry.find("taiyi.ignite.cursors.active").gauge()?.value())

            // Verify worker blocking queue depth & rejection counter
            assertEquals(1.0, registry.find("taiyi.worker.blocking.capacity").gauge()?.value())
            val firstStarted = CountDownLatch(1)
            val releaseFirst = CountDownLatch(1)
            val ctx = vertx.orCreateContext
            val first = async(Dispatchers.Default) {
                ctx.awaitBlockingUnordered {
                    firstStarted.countDown()
                    releaseFirst.await(5, TimeUnit.SECONDS)
                }
            }
            assertTrue(firstStarted.await(5, TimeUnit.SECONDS))
            val queuedSecond = async(Dispatchers.Default) {
                ctx.awaitBlockingUnordered { "second" }
            }
            // Wait until second task is queued
            var observedQueued = 0.0
            for (i in 0 until 50) {
                observedQueued = registry.find("taiyi.worker.blocking.queued").gauge()?.value() ?: 0.0
                if (observedQueued >= 1.0) break
                delay(20L)
            }
            assertEquals(1.0, registry.find("taiyi.worker.blocking.active").gauge()?.value())
            assertEquals(1.0, observedQueued, "Second blocking task should be observed in worker queue")

            // Third task exceeds maxQueued=1 and must increment rejected counter
            val rejected = runCatching { ctx.awaitBlockingUnordered { "third" } }.exceptionOrNull()
            assertTrue(rejected is BlockingTaskRejectedException, "Expected BlockingTaskRejectedException, got $rejected")
            assertEquals(1.0, registry.find("taiyi.worker.blocking.rejected").functionCounter()?.count())

            releaseFirst.countDown()
            first.await()
            queuedSecond.await()
            assertEquals(0.0, registry.find("taiyi.worker.blocking.active").gauge()?.value())
            assertEquals(0.0, registry.find("taiyi.worker.blocking.queued").gauge()?.value())

            // Verify connector health gauges (bounded, no connectorId label)
            val cfg = ConnectorConfig(
                id = connId,
                name = "Obs Test HTTP",
                type = ConnectorType.HTTP,
                configParams = mapOf("url" to "http://127.0.0.1:65535/noop", "method" to "POST")
            )
            val created = ConnectorFactory.create(cfg, camelContext).getOrThrow()
            assertNotNull(created)
            assertEquals(1.0, registry.find("taiyi.connectors.active").gauge()?.value())
            assertEquals(1.0, registry.find("taiyi.connectors.healthy").gauge()?.value())
            assertEquals(0.0, registry.find("taiyi.connectors.unhealthy").gauge()?.value())

            ConnectorFactory.recordFailure(connId)
            assertEquals(0.0, registry.find("taiyi.connectors.healthy").gauge()?.value())
            assertEquals(1.0, registry.find("taiyi.connectors.unhealthy").gauge()?.value())

            ConnectorFactory.recordSuccess(connId)
            assertEquals(1.0, registry.find("taiyi.connectors.healthy").gauge()?.value())
            assertEquals(0.0, registry.find("taiyi.connectors.unhealthy").gauge()?.value())

            ConnectorFactory.remove(connId)
            assertEquals(0.0, registry.find("taiyi.connectors.active").gauge()?.value())
            assertEquals(0.0, registry.find("taiyi.connectors.healthy").gauge()?.value())
            assertEquals(0.0, registry.find("taiyi.connectors.unhealthy").gauge()?.value())

            // Verify closeServers cancels the event-loop monitor timer cleanly
            val handle = ObservabilityHandle(null, registry, null, monitorTimerId)
            handle.closeServers(vertx)
            val countAfterClose = delayTimer.count()
            delay(150L)
            assertEquals(countAfterClose, delayTimer.count(), "Event-loop monitor timer must stop after closeServers")
        } finally {
            monitorTimerId?.let { vertx.cancelTimer(it) }
            ConnectorFactory.remove(connId)
            runCatching { camelContext.close() }
            runCatching { vertx.close().coAwait() }
            registry.close()
        }
    }
}
