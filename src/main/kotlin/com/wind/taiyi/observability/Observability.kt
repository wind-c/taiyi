package com.wind.taiyi.observability

import com.wind.taiyi.config.MetricsConfig
import com.wind.taiyi.config.TracingConfig
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.blockingTasksSnapshot
import com.wind.taiyi.verticles.ruleengine.ConnectorFactory
import io.micrometer.core.instrument.FunctionCounter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics
import io.micrometer.core.instrument.binder.system.ProcessorMetrics
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.resources.Resource
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor
import io.opentelemetry.sdk.trace.samplers.Sampler
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.http.HttpMethod
import io.vertx.core.http.HttpServer
import io.vertx.core.http.HttpServerOptions
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.micrometer.Label
import io.vertx.micrometer.MicrometerMetricsOptions
import io.vertx.micrometer.VertxPrometheusOptions
import io.vertx.micrometer.backends.BackendRegistries
import io.vertx.tracing.opentelemetry.OpenTelemetryTracingFactory
import org.slf4j.LoggerFactory
import java.time.Duration
import java.util.EnumSet
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

data class ObservabilityHandle(
    val openTelemetry: OpenTelemetrySdk?,
    val meterRegistry: MeterRegistry?,
    val prometheusServer: HttpServer? = null,
    val eventLoopMonitorTimerId: Long? = null,
    val shutdownTimeoutMs: Long = DEFAULT_SHUTDOWN_TIMEOUT_MS
) {
    companion object {
        const val DEFAULT_SHUTDOWN_TIMEOUT_MS = 10_000L
    }

    suspend fun closeServers(vertx: Vertx? = null) {
        eventLoopMonitorTimerId?.let { timerId -> vertx?.cancelTimer(timerId) }
        prometheusServer?.close()?.coAwait()
    }

    fun shutdown() {
        val failures = mutableListOf<Throwable>()
        runCatching {
            openTelemetry?.sdkTracerProvider?.shutdown()?.let { result ->
                result.join(shutdownTimeoutMs, TimeUnit.MILLISECONDS)
                check(result.isDone) { "Timed out waiting for tracer shutdown" }
                check(result.isSuccess) { "Tracer shutdown failed" }
            }
        }.onFailure { failures.add(it) }
        runCatching { meterRegistry?.close() }.onFailure { failures.add(it) }
        if (failures.isNotEmpty()) {
            throw IllegalStateException("Failed to shut down observability", failures.first()).apply {
                failures.drop(1).forEach { addSuppressed(it) }
            }
        }
    }
}

object Observability {
    private val logger = LoggerFactory.getLogger(Observability::class.java)
    private const val PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
    private const val DEFAULT_EVENT_LOOP_SAMPLE_INTERVAL_MS = 500L

    fun applyOptions(options: VertxOptions, metrics: MetricsConfig, tracing: TracingConfig): OpenTelemetrySdk? {
        val metricsOptions = buildMetricsOptions(metrics)
        if (metricsOptions != null) {
            options.setMetricsOptions(metricsOptions)
        }

        val openTelemetry = buildOpenTelemetry(tracing)
        if (openTelemetry != null) {
            options.setTracingOptions(io.vertx.tracing.opentelemetry.OpenTelemetryOptions())
        }

        return openTelemetry
    }

    fun createTracerFactory(openTelemetry: OpenTelemetrySdk): OpenTelemetryTracingFactory {
        return OpenTelemetryTracingFactory(openTelemetry)
    }

    fun initMetrics(metrics: MetricsConfig): MeterRegistry? {
        if (!metrics.enabled) {
            return null
        }

        val registry = BackendRegistries.getDefaultNow()
        if (registry != null) {
            if (metrics.tags.isNotEmpty()) {
                val tags = metrics.tags.flatMap { listOf(it.key, it.value) }
                registry.config().commonTags(*tags.toTypedArray())
            }
            // Bind JVM meters after commonTags so Prometheus never drops jvm_gc_pause_seconds
            // due to mismatched tag key sets.
            ClassLoaderMetrics().bindTo(registry)
            JvmMemoryMetrics().bindTo(registry)
            JvmGcMetrics().bindTo(registry)
            ProcessorMetrics().bindTo(registry)
            JvmThreadMetrics().bindTo(registry)
        }
        return registry
    }

    /**
     * Binds bounded operational metrics:
     * - Vert.x event-loop scheduling lag (timer + last lag ms gauge)
     * - Bounded blocking worker queue depth, active count, capacity, and rejections
     * - Ignite active continuous query listener and open cursor counts
     * - Runtime connector active / healthy / unhealthy counts (low-cardinality)
     */
    fun bindRuntimeMetrics(
        vertx: Vertx,
        registry: MeterRegistry,
        storageManager: StorageManager? = null,
        eventLoopSampleIntervalMs: Long = DEFAULT_EVENT_LOOP_SAMPLE_INTERVAL_MS
    ): Long {
        require(eventLoopSampleIntervalMs > 0L) { "eventLoopSampleIntervalMs must be positive" }

        // Event-loop scheduling delay monitor
        val intervalNanos = TimeUnit.MILLISECONDS.toNanos(eventLoopSampleIntervalMs)
        val lastDelayNanos = AtomicLong(0L)
        val expectedNextNanos = AtomicLong(System.nanoTime() + intervalNanos)
        val delayTimer = Timer.builder("taiyi.vertx.eventloop.delay")
            .description("Scheduling lag observed on the Vert.x event loop")
            .register(registry)
        Gauge.builder("taiyi.vertx.eventloop.delay.last.ms", lastDelayNanos) { it.get() / 1_000_000.0 }
            .description("Most recently sampled Vert.x event-loop scheduling delay in milliseconds")
            .register(registry)

        val timerId = vertx.setPeriodic(eventLoopSampleIntervalMs) {
            val now = System.nanoTime()
            val expected = expectedNextNanos.getAndSet(now + intervalNanos)
            val lagNanos = (now - expected).coerceAtLeast(0L)
            lastDelayNanos.set(lagNanos)
            delayTimer.record(lagNanos, TimeUnit.NANOSECONDS)
        }

        // Bounded blocking-task worker queue metrics
        Gauge.builder("taiyi.worker.blocking.active", vertx) { it.blockingTasksSnapshot().active.toDouble() }
            .description("Active tasks running inside the bounded blocking worker boundary")
            .register(registry)
        Gauge.builder("taiyi.worker.blocking.queued", vertx) { it.blockingTasksSnapshot().queued.toDouble() }
            .description("Queued tasks waiting for a bounded blocking worker slot")
            .register(registry)
        Gauge.builder("taiyi.worker.blocking.capacity", vertx) { it.blockingTasksSnapshot().maxQueued.toDouble() }
            .description("Configured maximum queue depth for bounded blocking tasks")
            .register(registry)
        FunctionCounter.builder("taiyi.worker.blocking.rejected", vertx) { it.blockingTasksSnapshot().rejectedTotal.toDouble() }
            .description("Total blocking tasks rejected because the queue was full")
            .register(registry)

        // Ignite listener / cursor gauges
        if (storageManager != null) {
            Gauge.builder("taiyi.ignite.listeners.active", storageManager) { it.activeAsyncListenerCount().toDouble() }
                .description("Active Ignite continuous query listeners")
                .register(registry)
            Gauge.builder("taiyi.ignite.cursors.active", storageManager) { it.activeAsyncCursorCount().toDouble() }
                .description("Open native Ignite continuous query cursors")
                .register(registry)
        }

        // Low-cardinality connector health summary
        Gauge.builder("taiyi.connectors.active", ConnectorFactory) { it.healthSummary().active.toDouble() }
            .description("Active runtime rule-engine connectors")
            .register(registry)
        Gauge.builder("taiyi.connectors.healthy", ConnectorFactory) { it.healthSummary().healthy.toDouble() }
            .description("Active runtime rule-engine connectors in healthy state")
            .register(registry)
        Gauge.builder("taiyi.connectors.unhealthy", ConnectorFactory) { it.healthSummary().unhealthy.toDouble() }
            .description("Active runtime rule-engine connectors whose last operation failed")
            .register(registry)

        return timerId
    }

    /**
     * Starts a dedicated Prometheus scrape endpoint whose registry collection runs
     * off the Vert.x event loop via unordered executeBlocking.
     */
    suspend fun startPrometheusServer(
        vertx: Vertx,
        metrics: MetricsConfig,
        registry: MeterRegistry?
    ): HttpServer? {
        if (!metrics.enabled || !metrics.registries.any { it.equals("prometheus", ignoreCase = true) }) {
            return null
        }
        val prometheusRegistry = registry as? PrometheusMeterRegistry ?: return null
        val scrapePath = metrics.path.ifBlank { "/metrics" }
        val server = vertx.createHttpServer(
            HttpServerOptions()
                .setHost("0.0.0.0")
                .setPort(metrics.port)
        )
        server.requestHandler { request ->
            if (request.path() != scrapePath) {
                request.response().setStatusCode(404).end()
                return@requestHandler
            }
            if (request.method() != HttpMethod.GET) {
                request.response().setStatusCode(405).end()
                return@requestHandler
            }
            val includedNames = request.params()
                .getAll("name[]")
                .filter { it.isNotBlank() }
                .toSet()
            vertx.executeBlocking({
                if (includedNames.isEmpty()) {
                    prometheusRegistry.scrape()
                } else {
                    prometheusRegistry.scrape(PROMETHEUS_CONTENT_TYPE, includedNames)
                }
            }, false).onSuccess { body ->
                if (!request.response().ended()) {
                    request.response()
                        .putHeader("content-type", PROMETHEUS_CONTENT_TYPE)
                        .end(body)
                }
            }.onFailure { failure ->
                logger.warn("Prometheus metrics scrape failed", failure)
                if (!request.response().ended()) {
                    request.response().setStatusCode(500).end("Metrics scrape failed")
                }
            }
        }
        return server.listen().coAwait()
    }

    private fun buildMetricsOptions(metrics: MetricsConfig): MicrometerMetricsOptions? {
        if (!metrics.enabled) {
            return null
        }

        // Only enable bounded, low-cardinality labels. Unbounded labels such as EB_ADDRESS,
        // HTTP_PATH, LOCAL, and REMOTE create per-reply/per-socket meters that bloat memory
        // and slow Prometheus scrapes to multi-second stalls.
        // JVM meters are bound in initMetrics() after commonTags are applied so every JVM meter
        // shares identical Prometheus tag keys.
        val options = MicrometerMetricsOptions()
            .setEnabled(true)
            .setJvmMetricsEnabled(false)
            .setLabels(
                EnumSet.of(
                    Label.HTTP_METHOD,
                    Label.HTTP_CODE
                )
            )

        if (metrics.registries.any { it.equals("prometheus", ignoreCase = true) }) {
            // Keep PrometheusMeterRegistry active, but do NOT start Vert.x's embedded server
            // because its handler scrapes synchronously on the event-loop thread.
            val prometheusOptions = VertxPrometheusOptions()
                .setEnabled(true)
                .setStartEmbeddedServer(false)
                .setEmbeddedServerEndpoint(metrics.path)

            options.setPrometheusOptions(prometheusOptions)
        }

        return options
    }

    private fun buildOpenTelemetry(tracing: TracingConfig): OpenTelemetrySdk? {
        if (!tracing.enabled) {
            return null
        }

        val exporterBuilder = OtlpGrpcSpanExporter.builder().setEndpoint(tracing.endpoint)
        tracing.headers.forEach { (key, value) -> exporterBuilder.addHeader(key, value) }

        val exporter = exporterBuilder.build()
        val resource = Resource.getDefault().merge(
            Resource.create(
                Attributes.of(
                    AttributeKey.stringKey("service.name"),
                    tracing.serviceName
                )
            )
        )

        val tracerProvider = SdkTracerProvider.builder()
            .setSampler(Sampler.parentBased(Sampler.traceIdRatioBased(tracing.sampleRate)))
            .addSpanProcessor(
                BatchSpanProcessor.builder(exporter)
                    .setScheduleDelay(Duration.ofMillis(800))
                    .build()
            )
            .setResource(resource)
            .build()

        return OpenTelemetrySdk.builder()
            .setTracerProvider(tracerProvider)
            .build()
    }
}
