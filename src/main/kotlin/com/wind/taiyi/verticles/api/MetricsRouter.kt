package com.wind.taiyi.verticles.api

import com.wind.taiyi.Application
import com.wind.taiyi.verticles.api.handler.JsonResponse
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.client.HttpResponse
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.coroutineRouter
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CancellationException
import org.slf4j.LoggerFactory

/**
 * Metrics API router
 * Provides metrics summary, timeseries data, and cluster node status
 */
object MetricsRouter {
    private val logger = LoggerFactory.getLogger(MetricsRouter::class.java)

    private const val DEFAULT_PROMETHEUS_HOST = "localhost"
    private const val DEFAULT_PROMETHEUS_PORT = 9090

    private val METRIC_MAPPINGS = mapOf(
        "mqtt.connections.active" to "mqtt_connections_active",
        "mqtt.connections.total" to "mqtt_connections_total",
        "mqtt.connections.errors" to "mqtt_connections_errors",
        "mqtt.messages.published" to "mqtt_messages_published",
        "mqtt.messages.received" to "mqtt_messages_received",
        "mqtt.messages.retained" to "mqtt_messages_retained",
        "mqtt.subscriptions.active" to "mqtt_subscriptions_active",
        "mqtt.subscriptions.total" to "mqtt_subscriptions_total",
        "rule.engine.evaluated" to "rule_engine_evaluated",
        "rule.engine.matched" to "rule_engine_matched",
        "rule.engine.actions.executed" to "rule_engine_actions_executed",
        "rule.engine.actions.failed" to "rule_engine_actions_failed"
    )
    private val ALLOWED_PROMETHEUS_METRICS = METRIC_MAPPINGS.values.toSet()

    fun create(vertx: Vertx, prometheusPort: Int = DEFAULT_PROMETHEUS_PORT, prometheusHost: String = DEFAULT_PROMETHEUS_HOST,
               scope: CoroutineScope, webClient: WebClient = WebClient.create(vertx)): Router {
        val router = Router.router(vertx)
        val host = if (prometheusHost.isBlank()) DEFAULT_PROMETHEUS_HOST else prometheusHost
        val port = if (prometheusPort <= 0) DEFAULT_PROMETHEUS_PORT else prometheusPort
        scope.coroutineRouter {
            router.get("/summary").coHandler { ctx ->
                handleMetricsSummary(ctx, webClient, host, port)
            }
            router.get("/timeseries").coHandler { ctx ->
                handleMetricsTimeseries(ctx, webClient, host, port)
            }
            router.get("/nodes").coHandler { ctx ->
                handleClusterNodes(ctx)
            }
        }
        return router
    }

    private suspend fun handleMetricsSummary(ctx: RoutingContext, webClient: WebClient, host: String, port: Int) {
        try {
            val summary = JsonObject()
            summary.put("connections", queryMetric(webClient, host, port, "mqtt_connections_active"))
            summary.put("connectionsTotal", queryMetric(webClient, host, port, "mqtt_connections_total"))
            summary.put("connectionErrors", queryMetric(webClient, host, port, "mqtt_connections_errors"))
            summary.put("messagesPublished", queryMetric(webClient, host, port, "mqtt_messages_published"))
            summary.put("messagesReceived", queryMetric(webClient, host, port, "mqtt_messages_received"))
            summary.put("messagesRetained", queryMetric(webClient, host, port, "mqtt_messages_retained"))
            summary.put("subscriptionsActive", queryMetric(webClient, host, port, "mqtt_subscriptions_active"))
            summary.put("subscriptionsTotal", queryMetric(webClient, host, port, "mqtt_subscriptions_total"))
            summary.put("rulesEvaluated", queryMetric(webClient, host, port, "rule_engine_evaluated"))
            summary.put("rulesMatched", queryMetric(webClient, host, port, "rule_engine_matched"))
            summary.put("actionsExecuted", queryMetric(webClient, host, port, "rule_engine_actions_executed"))
            summary.put("actionsFailed", queryMetric(webClient, host, port, "rule_engine_actions_failed"))
            ctx.response().putHeader("content-type", "application/json")
                .end(JsonResponse.success(summary).encode())
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.error("Error getting metrics summary", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Failed to get metrics summary", e.message).encode())
        }
    }

    private suspend fun queryMetric(webClient: WebClient, host: String, port: Int, prometheusName: String): Double {
        return try {
            val response: HttpResponse<io.vertx.core.buffer.Buffer> = webClient
                .get(port, host, "/metrics")
                .addQueryParam("name[]", prometheusName)
                .send()
                .coAwait()
            if (response.statusCode() == 200) parsePrometheusMetrics(response.bodyAsString(), prometheusName)
            else 0.0
        } catch (e: Exception) {
            if (e is CancellationException) throw e
            logger.warn("Failed to query metric: $prometheusName", e)
            0.0
        }
    }

    private fun parsePrometheusMetrics(body: String, metricName: String): Double {
        val pattern = Regex("${Regex.escape(metricName)}(?:\\{[^}]*\\})?\\s+([\\d.]+(?:e[+-]?\\d+)?)")
        return pattern.find(body)?.groupValues?.getOrNull(1)?.toDoubleOrNull() ?: 0.0
    }

    private suspend fun handleMetricsTimeseries(ctx: RoutingContext, webClient: WebClient, host: String, port: Int) {
        try {
            val query = ctx.queryParam("query").firstOrNull() ?: "mqtt_connections_active"
            val start = ctx.queryParam("start").firstOrNull()?.toLongOrNull()
                ?: (System.currentTimeMillis() / 1000 - 3600)
            val end = ctx.queryParam("end").firstOrNull()?.toLongOrNull()
                ?: (System.currentTimeMillis() / 1000)
            val step = ctx.queryParam("step").firstOrNull() ?: "15s"
            val prometheusQuery = resolvePrometheusQuery(query)
            if (prometheusQuery == null) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("query", "Unsupported metric query").encode())
                return
            }
            if (end < start || !isValidStep(step)) {
                ctx.response().setStatusCode(400).putHeader("content-type", "application/json")
                    .end(JsonResponse.validationError("range", "Invalid metrics range").encode())
                return
            }

            val response: HttpResponse<io.vertx.core.buffer.Buffer> = webClient
                .get(port, host, "/api/v1/query_range")
                .addQueryParam("query", prometheusQuery)
                .addQueryParam("start", start.toString())
                .addQueryParam("end", end.toString())
                .addQueryParam("step", step)
                .send()
                .coAwait()
            if (response.statusCode() == 200) {
                ctx.response().putHeader("content-type", "application/json").end(response.bodyAsString())
            } else {
                ctx.response().setStatusCode(response.statusCode()).putHeader("content-type", "application/json")
                    .end(JsonResponse.error("Prometheus query failed", "Status: ${response.statusCode()}").encode())
            }
        } catch (e: Exception) {
            logger.error("Error querying metrics timeseries", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Failed to query metrics", e.message).encode())
        }
    }

    private fun resolvePrometheusQuery(query: String): String? {
        return METRIC_MAPPINGS[query] ?: query.takeIf { it in ALLOWED_PROMETHEUS_METRICS }
    }

    private fun isValidStep(step: String): Boolean {
        return Regex("""\d+[smhd]""").matches(step)
    }

    private suspend fun handleClusterNodes(ctx: RoutingContext) {
        try {
            val nodes = resolveClusterNodes(ctx.vertx(), Application.config.api.port)
            val payload = JsonObject()
                .put("nodes", io.vertx.core.json.JsonArray(nodes))
                .put("currentNode", nodes.firstOrNull { it.getBoolean("current") == true })
                .put("timestamp", System.currentTimeMillis())
            ctx.response().putHeader("content-type", "application/json")
                .end(JsonResponse.success(payload).encode())
        } catch (e: Exception) {
            logger.error("Error getting cluster nodes", e)
            ctx.response().setStatusCode(500).putHeader("content-type", "application/json")
                .end(JsonResponse.error("Failed to get cluster nodes", e.message).encode())
        }
    }
}
