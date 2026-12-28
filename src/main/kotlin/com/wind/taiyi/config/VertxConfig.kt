package com.wind.taiyi.config

import io.vertx.core.VertxOptions
import io.vertx.core.eventbus.EventBusOptions
import io.vertx.core.json.JsonObject

/**
 * Vert.x 实例核心配置
 */
data class VertxConfig(
    val eventLoopPoolSize: Int,
    val workerPoolSize: Int,
    val maxEventLoopExecuteTime: Long,
    val maxWorkerExecuteTime: Long,
    val preferNativeTransport: Boolean,
    val storageType: String,
    val eventBus: EventBusConfig,
    val cluster: ClusterConfig,
    val blockingTasks: BlockingTasksConfig = BlockingTasksConfig()
) {
    companion object {
        fun fromJson(json: JsonObject): VertxConfig {
            return VertxConfig(
                eventLoopPoolSize = json.getInteger("eventLoopPoolSize", 8),
                workerPoolSize = json.getInteger("workerPoolSize", 20),
                maxEventLoopExecuteTime = json.getLong("maxEventLoopExecuteTime", 2000000000L),
                maxWorkerExecuteTime = json.getLong("maxWorkerExecuteTime", 60000000000L),
                preferNativeTransport = json.getBoolean("preferNativeTransport", false),
                storageType = json.getString("storageType", "ignite"),
                eventBus = EventBusConfig.fromJson(json.getJsonObject("eventBus", JsonObject())),
                cluster = ClusterConfig.fromJson(json.getJsonObject("cluster", JsonObject())),
                blockingTasks = BlockingTasksConfig.fromJson(json.getJsonObject("blockingTasks", JsonObject()))
            )
        }
    }

    fun toClusteredVertxOptions(): VertxOptions {
        return toStandaloneVertxOptions()
          .setEventBusOptions(eventBus.toEventbusOptions())
          .setHAGroup(cluster.haGroup)
          .setHAEnabled(cluster.enabled && cluster.ha)
          .setQuorumSize(cluster.quorumSize)
    }

    fun toStandaloneVertxOptions(): VertxOptions {
        return VertxOptions()
          .setEventLoopPoolSize(eventLoopPoolSize)
          .setWorkerPoolSize(workerPoolSize)
          .setMaxEventLoopExecuteTime(maxEventLoopExecuteTime)
          .setMaxWorkerExecuteTime(maxWorkerExecuteTime)
          .setPreferNativeTransport(preferNativeTransport)
    }
}

/** Limits shared by blocking storage work submitted through the Vert.x helper. */
data class BlockingTasksConfig(
    val maxConcurrent: Int = 16,
    val maxQueued: Int = 128
) {
    companion object {
        fun fromJson(json: JsonObject): BlockingTasksConfig = BlockingTasksConfig(
            maxConcurrent = json.getInteger("maxConcurrent", 16),
            maxQueued = json.getInteger("maxQueued", 128)
        )
    }
}

/**
 * EventBus 核心配置
 */
data class EventBusConfig(
    val host: String,
    val port: Int,
    val clusterPublicHost: String?,
    val clusterPublicPort: Int?,
    val sendBufferSize: Int,
    val receiveBufferSize: Int
) {
    companion object {
        fun fromJson(json: JsonObject): EventBusConfig {
            return EventBusConfig(
                host = json.getString("host", "0.0.0.0"),
                port = json.getInteger("port", 5701),
                clusterPublicHost = json.getString("clusterPublicHost", null),
                clusterPublicPort = json.getInteger("clusterPublicPort", null),
                sendBufferSize = json.getInteger("sendBufferSize", 32768),
                receiveBufferSize = json.getInteger("receiveBufferSize", 32768)
            )
        }
    }

    fun toEventbusOptions(): EventBusOptions {
        return EventBusOptions()
          .setHost(host)
          .setPort(port)
          .setSendBufferSize(sendBufferSize)
          .setReceiveBufferSize(receiveBufferSize)
          .also { opts ->
              clusterPublicHost?.let { opts.setClusterPublicHost(it) }
              clusterPublicPort?.let { opts.setClusterPublicPort(it) }
          }
    }
}

/**
 * 集群配置
 */
data class ClusterConfig(
    val enabled: Boolean,
    val nodeId: String,
    val ha: Boolean,
    val haGroup: String,
    val quorumSize: Int,
    val clusterManager: String,
    val clusterMode: String,
    val sharding: Sharding?
) {
    /** Only enabled cluster modes participate in startup dispatch. */
    internal fun validationErrors(): List<String> =
        if (enabled && clusterMode != "full" && clusterMode != "sharding") {
            listOf("vertx.cluster.clusterMode must be full or sharding")
        } else {
            emptyList()
        }

    companion object {
        fun fromJson(json: JsonObject): ClusterConfig {
            return ClusterConfig(
                enabled = json.getBoolean("enabled", false),
                nodeId = json.getString("nodeId", "node-001"),
                ha = json.getBoolean("ha", true),
                haGroup = json.getString("haGroup", "__DEFAULT__"),
                quorumSize = json.getInteger("quorumSize", 2),
                clusterManager = json.getString("clusterManager", "Ignite"),
                clusterMode = json.getString("clusterMode", "full"),
                sharding = Sharding.fromJson(json.getJsonObject("sharding"))
            )
        }
    }
}

data class Sharding(
    val shardKeyLevels: Int,
    val virtualNodeCount: Int
) {
    companion object {
        fun fromJson(json: JsonObject?): Sharding? {
            return json?.let {
                Sharding(
                    shardKeyLevels = json.getInteger("shardKeyLevels", 2),
                    virtualNodeCount = json.getInteger("virtualNodeCount", 100)
                )
            }
        }
    }
}
