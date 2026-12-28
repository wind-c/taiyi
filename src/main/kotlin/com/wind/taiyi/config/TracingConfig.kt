package com.wind.taiyi.config

import io.vertx.core.json.JsonObject

/**
 * Tracing configuration
 */
data class TracingConfig(
    val enabled: Boolean,
    val serviceName: String,
    val endpoint: String,
    val sampleRate: Double,
    val headers: Map<String, String>
) {
    companion object {
        fun fromJson(json: JsonObject): TracingConfig {
            return TracingConfig(
                enabled = json.getBoolean("enabled", false),
                serviceName = json.getString("serviceName", "taiyi-mqtt-broker"),
                endpoint = json.getString("endpoint", "http://localhost:4317"),
                sampleRate = json.getDouble("sampleRate", 1.0),
                headers = json.getJsonObject("headers", JsonObject()).map.mapValues { it.value.toString() }
            )
        }
    }
}
