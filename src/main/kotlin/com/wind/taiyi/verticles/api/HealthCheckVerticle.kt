package com.wind.taiyi.verticles.api

import com.wind.taiyi.config.HealthConfig
import com.wind.taiyi.health.HealthCheckService
import com.wind.taiyi.health.HealthStatus
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.http.HttpServer
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.Router
import io.vertx.ext.web.RoutingContext
import io.vertx.kotlin.coroutines.CoroutineRouterSupport
import io.vertx.kotlin.coroutines.CoroutineEventBusSupport
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableJob
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory

class HealthCheckVerticle : CoroutineVerticle(), CoroutineRouterSupport, CoroutineEventBusSupport {
    companion object {
        const val DETAILS_ADDRESS = "taiyi.health.details"
    }

    private val logger = LoggerFactory.getLogger(HealthCheckVerticle::class.java)
    private var httpServer: HttpServer? = null
    private lateinit var healthCheckService: HealthCheckService
    private lateinit var detailsJob: CompletableJob
    private var detailsConsumer: MessageConsumer<JsonObject>? = null

    override suspend fun start() {
        try {
            val healthConfig = HealthConfig.fromJson(config)
            val healthErrors = healthConfig.validationErrors()
            require(healthErrors.isEmpty()) { healthErrors.joinToString("; ") }
            if (!healthConfig.enabled) return
            healthCheckService = HealthCheckService(vertx, this, healthConfig)
            if (healthConfig.detailedOutput) {
                detailsJob = SupervisorJob(coroutineContext.job)
                detailsConsumer = vertx.eventBus().localConsumer<JsonObject>(DETAILS_ADDRESS).coHandler(detailsJob) { message ->
                    message.reply(healthCheckService.checkReadiness().toJson())
                }
                detailsConsumer?.completion()?.coAwait()
            }
            val router = Router.router(vertx)
            router.get(healthConfig.path).coHandler { ctx ->
                handleHealthCheck(ctx) { healthCheckService.checkLiveness().status }
            }
            router.get(healthConfig.readyPath).coHandler { ctx ->
                handleHealthCheck(ctx) { healthCheckService.checkReadiness().status }
            }

            val server = vertx.createHttpServer().requestHandler(router)
            httpServer = server
            // Account for the physical listener before a cancelled startup can roll back.
            withContext(NonCancellable) { server.listen(healthConfig.port, "127.0.0.1").coAwait() }
            currentCoroutineContext().ensureActive()
        } catch (failure: Exception) {
            val cleanup = runCatching { stop() }.exceptionOrNull()
            coroutineContext.job.cancel()
            if (cleanup != null) failure.addSuppressed(cleanup)
            throw failure
        }
    }

    override suspend fun stop() {
        withContext(NonCancellable) {
            val failures = mutableListOf<Throwable>()
            runCatching { detailsConsumer?.unregister()?.coAwait() }.onFailure { failures.add(it) }
            detailsConsumer = null
            if (::detailsJob.isInitialized) {
                runCatching { detailsJob.cancelAndJoin() }.onFailure { failures.add(it) }
            }
            if (::healthCheckService.isInitialized) {
                runCatching { healthCheckService.close() }.onFailure { failures.add(it) }
            }
            runCatching { httpServer?.close()?.coAwait() }.onFailure { failures.add(it) }
            httpServer = null
            if (failures.isNotEmpty()) throw IllegalStateException("Failed to stop health checks", failures.first()).apply {
                failures.drop(1).forEach { addSuppressed(it) }
            }
        }
    }

    private suspend fun handleHealthCheck(ctx: RoutingContext, check: suspend () -> HealthStatus) {
        val status = try {
            check()
        } catch (failure: CancellationException) {
            throw failure
        } catch (failure: Exception) {
            logger.error("Health check failed", failure)
            HealthStatus.DOWN
        }

        ctx.response()
            .setStatusCode(if (status == HealthStatus.UP) 200 else 503)
            .putHeader("Content-Type", "application/json")
            .putHeader("Cache-Control", "no-store")
            .end(JsonObject().put("status", status.name).encode()).coAwait()
    }
}
