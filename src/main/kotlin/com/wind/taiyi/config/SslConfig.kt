package com.wind.taiyi.config

import io.vertx.core.json.JsonObject

/**
 * SSL配置
 */
data class SslConfig(
    val enabled: Boolean,
    val keyStore: String,
    val keyStorePassword: String,
    val trustStore: String,
    val trustStorePassword: String,
    val clientAuth: String,
    val enabledCipherSuites: List<String>,
    val enabledProtocols: List<String>
) {
    companion object {
        fun fromJson(json: JsonObject): SslConfig {
            return SslConfig(
                enabled = json.getBoolean("enabled", false),
                keyStore = json.getString("keyStore", ""),
                keyStorePassword = json.getString("keyStorePassword", ""),
                trustStore = json.getString("trustStore", ""),
                trustStorePassword = json.getString("trustStorePassword", ""),
                clientAuth = json.getString("clientAuth", "NONE"),
                enabledCipherSuites = json.getJsonArray("enabledCipherSuites", io.vertx.core.json.JsonArray())
                  .map { it.toString() },
                enabledProtocols = json.getJsonArray("enabledProtocols", io.vertx.core.json.JsonArray())
                  .map { it.toString() }
            )
        }
    }
}
