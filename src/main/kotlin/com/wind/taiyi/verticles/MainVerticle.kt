package com.wind.taiyi.verticles

import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.CoroutineEventBusSupport
import io.vertx.core.eventbus.MessageConsumer
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.util.concurrent.atomic.AtomicBoolean
import org.slf4j.LoggerFactory
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.config.ConfigValidator
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import com.wind.taiyi.verticles.remote.RemoteDistributionVerticle

import com.wind.taiyi.verticles.api.ApiServerVerticle
import com.wind.taiyi.verticles.api.HealthCheckVerticle
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.ruleengine.RuleEngineVerticle
import com.wind.taiyi.verticles.sharding.SubscriptionShardingVerticle
import io.vertx.core.json.JsonObject

/**
 * 主Verticle - 由Vert.x运行时直接启动
 * 基于CoroutineVerticle实现，支持协程和配置管理
 */
class MainVerticle : CoroutineVerticle(), CoroutineEventBusSupport {
    companion object {
        const val SHUTDOWN_ADDRESS = "taiyi.lifecycle.shutdown"
        const val READINESS_ADDRESS = "taiyi.lifecycle.readiness"
    }

    private enum class Phase { API, CONNECTION, REMOTE, RULES, SESSION, HEALTH }
    private val logger = LoggerFactory.getLogger(MainVerticle::class.java)
    private lateinit var taiyiConfig: TaiyiConfig
    private val deploymentIds = mutableMapOf<Phase, String>()
    private val shutdownStarted = AtomicBoolean(false)
    private val shutdownFinished = CompletableDeferred<Unit>()
    private var shutdownConsumer: MessageConsumer<JsonObject>? = null
    private var readinessConsumer: MessageConsumer<JsonObject>? = null
    private var startupCommitted = false
    private var requiredPhases = emptySet<Phase>()

    override suspend fun start() {
        logger.info("Starting MainVerticle...")

        try {
            // Use the configuration provided by Vert.x
            logger.info("Using provided configuration...")
            taiyiConfig = TaiyiConfig.fromJson(config)
            val startupErrors = taiyiConfig.health.validationErrors() + taiyiConfig.vertx.cluster.validationErrors()
            require(startupErrors.isEmpty()) { startupErrors.joinToString("; ") }
            require(taiyiConfig.verticles.main.instances == 1) { "The broker requires one Main lifecycle owner" }
            require(taiyiConfig.verticles.rules.instances == 1) { "The broker requires one rule runtime owner" }
            if (taiyiConfig.vertx.cluster.enabled) {
                val instances = when (taiyiConfig.vertx.cluster.clusterMode) {
                    "full" -> taiyiConfig.verticles.remote.instances
                    "sharding" -> taiyiConfig.verticles.sharding.instances
                    else -> 1
                }
                require(instances == 1) { "The broker requires one cluster subscription owner" }
            }

            val productionValidation = ConfigValidator().validateProductionSecurity(taiyiConfig)
            check(productionValidation.isValid) { "Invalid production configuration: ${productionValidation.errors}" }

            requiredPhases = buildSet {
                addAll(listOf(Phase.API, Phase.CONNECTION, Phase.RULES, Phase.SESSION))
                if (taiyiConfig.vertx.cluster.enabled) add(Phase.REMOTE)
                if (taiyiConfig.health.enabled) add(Phase.HEALTH)
            }
            readinessConsumer = vertx.eventBus().localConsumer<JsonObject>(READINESS_ADDRESS).handler { message ->
                val activeDeployments = vertx.deploymentIDs()
                val ready = startupCommitted && !shutdownStarted.get() && requiredPhases.all { phase ->
                    deploymentIds[phase]?.let { it in activeDeployments } == true
                }
                message.reply(JsonObject().put("ready", ready))
            }
            readinessConsumer?.completion()?.coAwait()

            // Deploy all sub-verticles
            deployAllVerticles()
            shutdownConsumer = vertx.eventBus().localConsumer<JsonObject>(SHUTDOWN_ADDRESS).handler { message ->
                launch {
                    try {
                        shutdownChildren()
                        message.reply(null)
                    } catch (failure: Exception) {
                        logger.error("Failed to drain broker deployments", failure)
                        message.fail(500, failure.message ?: "Broker shutdown failed")
                    }
                }
            }
            shutdownConsumer?.completion()?.coAwait()
            currentCoroutineContext().ensureActive()
            startupCommitted = true

            logger.info("MainVerticle started successfully")
        } catch (e: Exception) {
            val cleanup = runCatching { shutdownChildren() }.exceptionOrNull()
            coroutineContext.job.cancel()
            logger.error("Failed to start MainVerticle", e)
            if (cleanup != null) throw IllegalStateException("Broker startup and rollback failed", e).apply {
                addSuppressed(cleanup)
            }
            throw e
        }
    }

    override suspend fun stop() {
        logger.info("Stopping MainVerticle...")
        withContext(NonCancellable) {
            val failures = mutableListOf<Throwable>()
            runCatching { shutdownChildren() }.onFailure { failures.add(it) }
            runCatching { shutdownConsumer?.unregister()?.coAwait() }.onFailure { failures.add(it) }
            shutdownConsumer = null
            if (failures.isNotEmpty()) throw IllegalStateException("Failed to stop Main lifecycle owner", failures.first()).apply {
                failures.drop(1).forEach { addSuppressed(it) }
            }
        }
    }

    /** Called through the local control plane before Vert.x starts automatic child undeployment. */
    private suspend fun shutdownChildren() {
        withContext(NonCancellable) {
            if (shutdownStarted.compareAndSet(false, true)) {
                val failures = mutableListOf<Throwable>()
                Phase.entries.forEach { phase ->
                    deploymentIds.remove(phase)?.let { id ->
                        if (id in vertx.deploymentIDs()) {
                            runCatching { vertx.undeploy(id).coAwait() }.onFailure { failures.add(it) }
                        }
                    }
                }
                runCatching { readinessConsumer?.unregister()?.coAwait() }.onFailure { failures.add(it) }
                readinessConsumer = null
                if (failures.isEmpty()) shutdownFinished.complete(Unit)
                else shutdownFinished.completeExceptionally(
                    IllegalStateException("Failed to drain broker deployments", failures.first()).apply {
                        failures.drop(1).forEach { addSuppressed(it) }
                    }
                )
            }
            shutdownFinished.await()
        }
    }

    private suspend fun deployOwned(action: suspend () -> Unit) {
        // A cancelled waiter must still record the actual deployment result before rollback.
        withContext(NonCancellable) { action() }
        currentCoroutineContext().ensureActive()
    }

    /**
     * Deploy all sub-verticles
     */
    private suspend fun deployAllVerticles() {
        logger.info("Deploying all verticles...")

        if (taiyiConfig.health.enabled) {
            deployOwned {
                deploymentIds[Phase.HEALTH] = vertx.deployVerticle(HealthCheckVerticle(),
                    io.vertx.core.DeploymentOptions().setConfig(JsonObject.mapFrom(taiyiConfig.health))).coAwait()
            }
        }

        // Keep dependencies alive until ingress has drained, and finish startup before opening ingress.
        deployOwned { deploySessionMaintainVerticles() }
        deployOwned { deployRulesEngineVerticles() }
        if (taiyiConfig.vertx.cluster.enabled) {
            when(taiyiConfig.vertx.cluster.clusterMode) {
                "full" -> deployOwned { deployRemoteDistributionVerticles() }
                "sharding" -> deployOwned { deploySubscriptionShardingVerticles() }
            }
        }
        deployOwned { deployConnectionVerticles() }
        deployOwned { deployApiServerVerticles() }
        logger.info("All verticles deployment initiated")
    }

    /**
     * 部署连接管理Verticle
     */
    private suspend fun deployConnectionVerticles() {
        try {
            val verticleConfig = taiyiConfig.verticles.connection
            val deploymentOptions = verticleConfig.toDeploymentOptions()
            deploymentOptions.config = JsonObject.mapFrom(taiyiConfig.mqtt)
            val deploymentId = vertx.deployVerticle(
                ConnectionVerticle::class.java.name,
                deploymentOptions
            ).coAwait()
            deploymentIds[Phase.CONNECTION] = deploymentId
            logger.info("ConnectionVerticle deployed id: $deploymentId (${verticleConfig.instances} instances)")
        } catch (e: Exception) {
            logger.error("Failed to deploy ConnectionVerticle", e)
            throw e
        }
    }

    /**
     * 部署session维护Verticle
     */
    private suspend fun deploySessionMaintainVerticles() {
        try {

            val deploymentId = vertx.deployVerticle(
              SessionMaintainVerticle::class.java.name,
              io.vertx.core.DeploymentOptions().setConfig(
                  JsonObject().put("publicationReadinessAddress", READINESS_ADDRESS)
              )
            ).coAwait()
            deploymentIds[Phase.SESSION] = deploymentId
            logger.info("SessionMaintainerVerticle deployed id: $deploymentId (1 instances)")
        } catch (e: Exception) {
            logger.error("Failed to deploy SessionMaintainerVerticle", e)
            throw e
        }
    }

    /**
     * 部署远程分发Verticle
     */
    private suspend fun deployRemoteDistributionVerticles() {
        try {
            val verticleConfig = taiyiConfig.verticles.remote
            val deploymentOptions = verticleConfig.toDeploymentOptions()
            val deploymentId = vertx.deployVerticle(
              RemoteDistributionVerticle::class.java.name,
              deploymentOptions
            ).coAwait()
            deploymentIds[Phase.REMOTE] = deploymentId
            logger.info("RemoteDistributionVerticle deployed id: $deploymentId (${verticleConfig.instances} instances)")
        } catch (e: Exception) {
            logger.error("Failed to deploy RemoteDistributionVerticle", e)
            throw e
        }
    }

    /**
     * 部署集群订阅分片Verticle
     */
    private suspend fun deploySubscriptionShardingVerticles() {
        try {
          val verticleConfig = taiyiConfig.verticles.sharding
          val deploymentOptions = verticleConfig.toDeploymentOptions()
          deploymentOptions.config = JsonObject()
              .put("clusterType", taiyiConfig.vertx.cluster.clusterManager)
              .put(
                  "sharding",
                  JsonObject()
                      .put(
                          "virtualNodeCount",
                          taiyiConfig.vertx.cluster.sharding?.virtualNodeCount ?: 150
                      )
                      .put(
                          "shardKeyLevels",
                          taiyiConfig.vertx.cluster.sharding?.shardKeyLevels ?: 2
                      )
              )
          val deploymentId = vertx.deployVerticle(
              SubscriptionShardingVerticle::class.java.name,
                deploymentOptions
          ).coAwait()
          deploymentIds[Phase.REMOTE] = deploymentId
          logger.info("SubscriptionShardingVerticle deployed id: $deploymentId (${verticleConfig.instances} instances)")
      } catch (e: Exception) {
          logger.error("Failed to deploy SubscriptionShardingVerticle", e)
          throw e
      }
    }

    /**
     * 部署API服务器Verticle
     */
    private suspend fun deployApiServerVerticles() {
        try {
            val verticleConfig = taiyiConfig.verticles.api
            val deploymentOptions = verticleConfig.toDeploymentOptions()
            deploymentOptions.config = JsonObject.mapFrom(taiyiConfig.api)
            val deploymentId = vertx.deployVerticle(
              ApiServerVerticle::class.java.name,
              deploymentOptions
            ).coAwait()
            deploymentIds[Phase.API] = deploymentId
            logger.info("ApiServerVerticle deployed id: $deploymentId (${verticleConfig.instances} instances)")
        } catch (e: Exception) {
            logger.error("Failed to deploy ApiServerVerticle", e)
            throw e
        }
    }

    /**
     * 部署规则引擎Verticle
     */
    private suspend fun deployRulesEngineVerticles() {
        try {
            val verticleConfig = taiyiConfig.verticles.rules
            val deploymentOptions = verticleConfig.toDeploymentOptions()
            val deploymentId = vertx.deployVerticle(
              RuleEngineVerticle::class.java.name,
              deploymentOptions
            ).coAwait()
            deploymentIds[Phase.RULES] = deploymentId
            logger.info("RulesEngineVerticle deployed id: $deploymentId (${verticleConfig.instances} instances)")
        } catch (e: Exception) {
            logger.error("Failed to deploy RulesEngineVerticle", e)
            throw e
        }
    }
}
