package com.wind.taiyi.config

import io.vertx.core.json.JsonObject

/**
 * 指标配置
 */
data class MetricsConfig(
    val enabled: Boolean,
    val host: String,
    val port: Int,
    val path: String,
    val registries: List<String>,
    val exporters: List<ExporterConfig>,
    val tags: Map<String, String>
) {
    companion object {
        fun fromJson(json: JsonObject): MetricsConfig {
            return MetricsConfig(
                enabled = json.getBoolean("enabled", true),
                host = json.getString("host", "localhost"),
                port = json.getInteger("port", 9090),
                path = json.getString("path", "/metrics"),
                registries = json.getJsonArray("registries", io.vertx.core.json.JsonArray().add("prometheus"))
                  .map { it.toString() },
                exporters = json.getJsonArray("exporters", io.vertx.core.json.JsonArray())
                  .map { ExporterConfig.fromJson(it as JsonObject) },
                tags = json.getJsonObject("tags", JsonObject()).map.mapValues { it.value.toString() }
            )
        }
    }
}

/**
 * 导出器配置
 */
data class ExporterConfig(
    val type: String,
    val config: Map<String, Any>
) {
    companion object {
        fun fromJson(json: JsonObject): ExporterConfig {
            return ExporterConfig(
                type = json.getString("type", "prometheus"),
                config = json.map.filterKeys { it != "type" }
            )
        }
    }
}
