package com.wind.taiyi.config

import com.wind.taiyi.verticles.MainVerticle
import io.vertx.core.json.JsonObject
import io.vertx.core.ThreadingModel
import io.vertx.core.DeploymentOptions

/**
 * Verticle配置集合
 */
data class AllVerticleConfig(
    val main: VerticleConfig,
    val connection: VerticleConfig,
    val remote: VerticleConfig,
    val sharding: VerticleConfig,
    val api: VerticleConfig,
    val rules: VerticleConfig
) {
    companion object {
        fun fromJson(json: JsonObject): AllVerticleConfig {
            return AllVerticleConfig(
                main = VerticleConfig.fromJson(json.getJsonObject("main", JsonObject())),
                connection = VerticleConfig.fromJson(json.getJsonObject("connection", JsonObject())),
                remote = VerticleConfig.fromJson(json.getJsonObject("remote", JsonObject())),
                sharding = VerticleConfig.fromJson(json.getJsonObject("sharding", JsonObject())),
                api = VerticleConfig.fromJson(json.getJsonObject("api", JsonObject())),
                rules = VerticleConfig.fromJson(json.getJsonObject("rules", JsonObject()))
            )
        }
    }
}

/**
 * 单个Verticle配置
 */
data class VerticleConfig(
    val instances: Int,
    val workerPoolSize: Int,
    val threadingModel: ThreadingModel,
    val ha: Boolean,
    val maxInFlight: Int = 8192
) {
    companion object {
        fun fromJson(json: JsonObject): VerticleConfig {
            return VerticleConfig(
                instances = json.getInteger("instances", 1),
                workerPoolSize = json.getInteger("workerPoolSize", 20),
                ha = json.getBoolean("ha", false),
                maxInFlight = json.getInteger("maxInFlight", 8192),
                threadingModel = when (json.getString("threadingModel", "event_loop")) {
                    "event_loop" -> ThreadingModel.EVENT_LOOP
                    "worker" -> ThreadingModel.WORKER
                    "virtual_thread" -> ThreadingModel.VIRTUAL_THREAD
                    else -> ThreadingModel.EVENT_LOOP
                }
            )
        }
    }

    fun toDeploymentOptions(): DeploymentOptions {
        return DeploymentOptions()
          .setInstances(instances)
          .setHa(ha)
          .setWorkerPoolSize(workerPoolSize)
          .setThreadingModel(threadingModel)
    }
}
