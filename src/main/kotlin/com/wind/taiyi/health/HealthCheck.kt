package com.wind.taiyi.health

import com.wind.taiyi.Application
import com.wind.taiyi.config.HealthConfig
import com.wind.taiyi.utils.awaitStorageOperation
import com.wind.taiyi.verticles.MainVerticle
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.internal.VertxInternal
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.spi.cluster.ignite.IgniteClusterManager
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.job
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import java.time.Instant

/**
 * 健康检查状态
 */
enum class HealthStatus {
    UP,      // 服务正常
    DOWN,    // 服务不可用
    DEGRADED // 服务降级（部分功能不可用）
}

/**
 * 组件健康检查结果
 */
data class ComponentHealth(
    val name: String,
    val status: HealthStatus,
    val message: String? = null,
    val details: Map<String, Any>? = null,
    val responseTimeMs: Long? = null
)

/**
 * 整体健康检查结果
 */
data class HealthCheckResult(
    val status: HealthStatus,
    val timestamp: Instant,
    val components: List<ComponentHealth>,
    val version: String,
    val uptime: Long
) {
    fun toJson(): JsonObject = JsonObject()
        .put("status", status.name)
        .put("timestamp", timestamp.toString())
        .put("components", JsonArray(components.map { it.toJson() }))

    private fun ComponentHealth.toJson(): JsonObject = JsonObject()
        .put("name", name)
        .put("status", status.name)
        .apply {
            responseTimeMs?.let { put("responseTimeMs", it) }
        }
}

/**
 * 健康检查服务
 * 提供 /health (liveness) 和 /ready (readiness) 检查
 */
class HealthCheckService(private val vertx: Vertx, scope: CoroutineScope, private val config: HealthConfig) {
    private val logger = LoggerFactory.getLogger(HealthCheckService::class.java)
    private val startTime = System.currentTimeMillis()
    private val version = Application::class.java.`package`?.implementationVersion ?: "1.0.0-SNAPSHOT"

    // Only the completed storage observation may be reused; lifecycle queries stay fresh.
    private var cachedStorage: Pair<Long, ComponentHealth>? = null
    private val probeJob = SupervisorJob(scope.coroutineContext.job)
    private val probeScope = CoroutineScope(scope.coroutineContext + probeJob)
    private val probeMutex = Mutex()
    private var inFlight: Deferred<HealthCheckResult>? = null
    private var stopping = false

    /**
     * Liveness 检查 - 检查应用是否存活
     * 用于 K8s livenessProbe
     * 只检查基本存活状态，不检查依赖服务
     */
    suspend fun checkLiveness(): HealthCheckResult {
        // Serving this request proves the health event loop can respond; readiness owns dependencies.
        return HealthCheckResult(
            status = HealthStatus.UP,
            timestamp = Instant.now(),
            components = emptyList(),
            version = version,
            uptime = System.currentTimeMillis() - startTime
        )
    }

    /**
     * Readiness 检查 - 检查应用是否准备好接收流量
     * 用于 K8s readinessProbe
     * 检查所有关键依赖服务
     */
    suspend fun checkReadiness(): HealthCheckResult {
        return withTimeoutOrNull(config.timeoutMs.toLong()) {
            if (!isMainReady()) return@withTimeoutOrNull unavailable("lifecycle")
            if (!isClusterRuntimeReady()) return@withTimeoutOrNull unavailable("cluster")
            val probe = probeMutex.withLock {
                if (stopping) null
                else inFlight?.takeUnless { it.isCompleted }
                    ?: probeScope.async { performReadiness() }.also { inFlight = it }
            }
            val result = probe?.await() ?: return@withTimeoutOrNull unavailable("lifecycle")
            val lifecycleStartedAt = System.nanoTime()
            val mainReady = isMainReady()
            val lifecycle = ComponentHealth("lifecycle", if (mainReady) HealthStatus.UP else HealthStatus.DOWN,
                responseTimeMs = (System.nanoTime() - lifecycleStartedAt) / 1_000_000)
            if (!mainReady) result.copy(status = HealthStatus.DOWN, timestamp = Instant.now(),
                components = listOf(lifecycle) + result.components)
            else if (!isClusterRuntimeReady()) unavailable("cluster")
            else result.copy(timestamp = Instant.now(), components = listOf(lifecycle) + result.components)
        } ?: unavailable("readiness")
    }

    private fun unavailable(component: String) = HealthCheckResult(
            status = HealthStatus.DOWN,
            timestamp = Instant.now(),
            components = listOf(ComponentHealth(component, HealthStatus.DOWN)),
            version = version,
            uptime = System.currentTimeMillis() - startTime
        )

    private suspend fun isMainReady(): Boolean {
        return try {
            vertx.eventBus().request<JsonObject>(MainVerticle.READINESS_ADDRESS, JsonObject(),
                DeliveryOptions().setLocalOnly(true).setSendTimeout(config.timeoutMs.toLong()))
                .coAwait().body().getBoolean("ready", false)
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: Exception) {
            logger.debug("Main readiness unavailable", failure)
            false
        }
    }

    private fun isClusterRuntimeReady(): Boolean {
        val manager = (vertx as? VertxInternal)?.clusterManager()
        return if (Application.config.vertx.cluster.enabled) {
            vertx.isClustered && manager is IgniteClusterManager && manager.isActive && !manager.nodeId.isNullOrBlank()
        } else {
            !vertx.isClustered && manager == null
        }
    }

    suspend fun close() {
        withContext(NonCancellable) {
            probeMutex.withLock { stopping = true }
            // A waiter deadline cannot cancel or relinquish an entered physical operation.
            probeJob.cancelAndJoin()
        }
    }

    private suspend fun performReadiness(): HealthCheckResult {
        val components = mutableListOf(checkStorageHealth())

        // Cluster membership is observed after storage, within the same owned probe.
        if (Application.config.vertx.cluster.enabled) {
            components.add(checkClusterHealth())
        }

        // 计算整体状态
        val overallStatus = calculateOverallStatus(components)

        val result = HealthCheckResult(
            status = overallStatus,
            timestamp = Instant.now(),
            components = components,
            version = version,
            uptime = System.currentTimeMillis() - startTime
        )

        return result
    }

    /**
     * 检查存储服务健康状态
     */
    private suspend fun checkStorageHealth(): ComponentHealth {
        val cacheTtlNanos = config.cacheSeconds.toLong() * 1_000_000_000
        cachedStorage?.let { (completedAt, component) ->
            if (cacheTtlNanos > 0 && System.nanoTime() - completedAt < cacheTtlNanos) return component
        }

        val startedAt = System.nanoTime()
        val observation = try {
            awaitStorageOperation {
                val outcome = try {
                    Application.storageManager.checkReadiness()
                    Result.success(Unit)
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (failure: Exception) {
                    Result.failure<Unit>(failure)
                }
                // Count TTL from physical completion, even if the event loop resumes later.
                System.nanoTime() to outcome
            }
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: Exception) {
            System.nanoTime() to Result.failure<Unit>(failure)
        }
        observation.second.exceptionOrNull()?.let { logger.error("Storage health check failed", it) }
        val component = ComponentHealth(
            name = "storage",
            status = if (observation.second.isSuccess) HealthStatus.UP else HealthStatus.DOWN,
            message = if (observation.second.isSuccess) null else "Storage unavailable",
            responseTimeMs = (observation.first - startedAt) / 1_000_000
        )
        if (cacheTtlNanos > 0) cachedStorage = observation.first to component
        return component
    }

    /**
     * 检查集群健康状态
     */
    private suspend fun checkClusterHealth(): ComponentHealth {
        val startedAt = System.nanoTime()
        return try {
            val ready = awaitStorageOperation {
                val manager = (vertx as? VertxInternal)?.clusterManager() as? IgniteClusterManager
                if (manager == null || !manager.isActive) false
                else {
                    val nodeId = manager.nodeId
                    // Manager membership uses Ignite UUIDs, not the broker's consistent ID.
                    !nodeId.isNullOrBlank() && nodeId in manager.nodes && manager.isActive && manager.nodeId == nodeId
                }
            }
            ComponentHealth(
                name = "cluster",
                status = if (ready) HealthStatus.UP else HealthStatus.DOWN,
                responseTimeMs = (System.nanoTime() - startedAt) / 1_000_000
            )
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (e: Exception) {
            logger.error("Cluster health check failed", e)
            ComponentHealth(
                name = "cluster",
                status = HealthStatus.DOWN,
                responseTimeMs = (System.nanoTime() - startedAt) / 1_000_000
            )
        }
    }

    /**
     * 计算整体健康状态
     */
    private fun calculateOverallStatus(components: List<ComponentHealth>): HealthStatus {
        val criticalComponents = setOf("lifecycle", "storage", "cluster")

        val criticalDown = components
            .filter { it.name in criticalComponents }
            .any { it.status == HealthStatus.DOWN }

        val anyDown = components.any { it.status == HealthStatus.DOWN }
        val anyDegraded = components.any { it.status == HealthStatus.DEGRADED }

        return when {
            criticalDown -> HealthStatus.DOWN
            anyDown -> HealthStatus.DEGRADED
            anyDegraded -> HealthStatus.DEGRADED
            else -> HealthStatus.UP
        }
    }
}
