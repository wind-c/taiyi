package com.wind.taiyi.config

import io.vertx.core.json.JsonObject

/**
 * API配置
 */
data class ApiConfig(
    val port: Int,
    val ssl: SslConfig,
    val cors: CorsConfig,
    val jwt: JwtConfig,
    val rateLimit: HttpRateLimitConfig,
    val connectorTestPolicy: ConnectorTestPolicyConfig = ConnectorTestPolicyConfig()
) {
    companion object {
        fun fromJson(json: JsonObject): ApiConfig {
            return ApiConfig(
                port = json.getInteger("port", 8080),
                ssl = SslConfig.fromJson(json.getJsonObject("ssl", JsonObject())),
                cors = CorsConfig.fromJson(json.getJsonObject("cors", JsonObject())),
                jwt = JwtConfig.fromJson(json.getJsonObject("jwt", JsonObject())),
                rateLimit = HttpRateLimitConfig.fromJson(json.getJsonObject("rateLimit", JsonObject())),
                connectorTestPolicy = ConnectorTestPolicyConfig.fromJson(
                    json.getJsonObject("connectorTestPolicy", JsonObject())
                )
            )
        }
    }
}

/**
 * Outbound SSRF protection policy for `POST /api/connectors/:id/test`.
 *
 * - Cloud metadata and link-local addresses are blocked unless explicitly allowlisted.
 * - When [allowedHosts] is non-empty, every extracted connector host must match an entry
 *   (exact hostname, `*.domain` wildcard, or IPv4/IPv6 CIDR).
 * - When [allowPrivateNetworks] is false (production default), loopback, RFC1918 private,
 *   CGNAT, IPv6 ULA, and multicast targets are rejected unless explicitly allowlisted.
 */
data class ConnectorTestPolicyConfig(
    val allowPrivateNetworks: Boolean = false,
    val allowedHosts: List<String> = emptyList()
) {
    companion object {
        fun fromJson(json: JsonObject): ConnectorTestPolicyConfig {
            val defaultAllowPrivate = runCatching { RuntimeProfile.current() == "development" }.getOrDefault(false)
            val allowPrivate = json.getBoolean("allowPrivateNetworks", defaultAllowPrivate)
            val allowed = json.getJsonArray("allowedHosts", io.vertx.core.json.JsonArray())
                .mapNotNull { it?.toString()?.trim()?.takeIf(String::isNotEmpty) }
            return ConnectorTestPolicyConfig(
                allowPrivateNetworks = allowPrivate,
                allowedHosts = allowed
            )
        }
    }
}

/**
 * CORS配置
 */
data class CorsConfig(
    val enabled: Boolean,
    val allowedOrigins: List<String>,
    val allowedMethods: List<String>,
    val allowedHeaders: List<String>,
    val allowCredentials: Boolean,
    val maxAge: Int
) {
    companion object {
        fun fromJson(json: JsonObject): CorsConfig {
            return CorsConfig(
                enabled = json.getBoolean("enabled", true),
                allowedOrigins = json.getJsonArray("allowedOrigins", io.vertx.core.json.JsonArray().add("*"))
                  .map { it.toString() },
                allowedMethods = json.getJsonArray("allowedMethods",
                  io.vertx.core.json.JsonArray().add("GET").add("POST").add("PUT").add("DELETE").add("OPTIONS"))
                  .map { it.toString() },
                allowedHeaders = json.getJsonArray("allowedHeaders",
                  io.vertx.core.json.JsonArray().add("Content-Type").add("Authorization"))
                  .map { it.toString() },
                allowCredentials = json.getBoolean("allowCredentials", false),
                maxAge = json.getInteger("maxAge", 3600)
            )
        }
    }
}

/**
 * JWT配置
 */
data class JwtConfig(
    val secret: String,
    val expirationTime: Long,
    val issuer: String,
    val audience: String,
    val algorithm: String
) {
    /** Shared by validated loading and direct API deployment. */
    internal fun validationErrors(): List<String> = buildList {
        if (secret.isBlank()) add("JWT secret cannot be empty")
        if (secret == "taiyi-mqtt-broker-secret-key") add("JWT secret must not use the default value")
        if (issuer.isBlank()) add("JWT issuer cannot be empty")
        if (audience.isBlank()) add("JWT audience cannot be empty")
        if (algorithm !in SUPPORTED_ALGORITHMS) {
            add("JWT algorithm must be one of ${SUPPORTED_ALGORITHMS.joinToString()}")
        }
        if (expirationTime !in 1_000L..(Int.MAX_VALUE.toLong() * 1_000L)) {
            add("JWT expiration time must be between 1000 and ${Int.MAX_VALUE.toLong() * 1_000L} milliseconds")
        }
    }

    companion object {
        private val SUPPORTED_ALGORITHMS = setOf("HS256", "HS384", "HS512")

        fun fromJson(json: JsonObject): JwtConfig {
            return JwtConfig(
                secret = json.getString("secret", ""),
                expirationTime = json.getLong("expirationTime", 3600000L),
                issuer = json.getString("issuer", "taiyi-mqtt-broker"),
                audience = json.getString("audience", "taiyi-clients"),
                algorithm = json.getString("algorithm", "HS256")
            )
        }
    }
}

/**
 * 速率限制配置
 */
data class HttpRateLimitConfig(
    val enabled: Boolean,
    val requestsPerSecond: Int,
    val burstSize: Int
) {
    /** Shared by validated loading and direct API deployment. */
    internal fun validationErrors(): List<String> = buildList {
        if (enabled) {
            if (requestsPerSecond <= 0) add("Rate limit requests per second must be greater than 0")
            if (burstSize <= 0) add("Rate limit burst size must be greater than 0")
        }
    }

    companion object {
        fun fromJson(json: JsonObject): HttpRateLimitConfig {
            val enabled = json.getBoolean("enabled", false)
            fun integer(field: String, defaultValue: Int): Int {
                if (!enabled) return json.getInteger(field, defaultValue)
                val raw = json.getValue(field, defaultValue)
                val message = "api.rateLimit.$field must be an integer within the Int range"
                require(raw is Byte || raw is Short || raw is Int || raw is Long) { message }
                val value = (raw as Number).toLong()
                require(value in Int.MIN_VALUE.toLong()..Int.MAX_VALUE.toLong()) { message }
                return value.toInt()
            }
            return HttpRateLimitConfig(
                enabled = enabled,
                requestsPerSecond = integer("requestsPerSecond", 100),
                burstSize = integer("burstSize", 200)
            )
        }
    }
}
