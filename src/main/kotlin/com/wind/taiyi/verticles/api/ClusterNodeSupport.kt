package com.wind.taiyi.verticles.api

import com.wind.taiyi.Application
import com.wind.taiyi.storage.ignite.IgniteConfigurator.ADVERTISED_ENDPOINTS_ATTRIBUTE
import io.vertx.core.Vertx
import io.vertx.core.internal.VertxInternal
import io.vertx.core.json.DecodeException
import io.vertx.core.json.JsonObject
import io.vertx.spi.cluster.ignite.IgniteClusterManager
import org.slf4j.LoggerFactory

private val logger = LoggerFactory.getLogger("com.wind.taiyi.verticles.api.ClusterNodeSupport")

internal fun resolveClusterNodes(vertx: Vertx, apiPort: Int): List<JsonObject> {
    val config = Application.config
    val localId = Application.nodeId

    fun entry(nodeId: String, current: Boolean, endpoints: JsonObject): JsonObject {
        return endpoints.put("id", nodeId)
            .put("status", "online")
            .put("current", current)
    }

    val clusterManager = if (Application.isCluster) (vertx as? VertxInternal)?.clusterManager() else null
    if (clusterManager !is IgniteClusterManager) {
        return listOf(entry(localId, true, config.advertisedEndpoints.resolve(config, apiPort)))
    }

    val cluster = clusterManager.igniteInstance.cluster()
    val localBootId = cluster.localNode().id()
    return cluster.nodes().map { node ->
        val nodeId = node.consistentId().toString()
        val current = node.id() == localBootId
        val endpoints = if (current) {
            config.advertisedEndpoints.resolve(config, apiPort)
        } else {
            val advertised = node.attribute<Any>(ADVERTISED_ENDPOINTS_ATTRIBUTE) as? String
            try {
                advertised?.let(::JsonObject) ?: JsonObject()
            } catch (_: DecodeException) {
                logger.warn("Invalid advertised endpoints for cluster node {}", nodeId)
                JsonObject()
            }
        }
        entry(nodeId, current, endpoints)
    }
}
