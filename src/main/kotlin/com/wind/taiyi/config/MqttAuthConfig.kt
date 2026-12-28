package com.wind.taiyi.config

import io.vertx.core.json.JsonObject

/**
 * Mqtt 认证和授权配置
 */
data class MqttAuthConfig(
    val authentication: AuthenticationConfig,
    val authorization: AuthorizationConfig
) {
    companion object {
        fun fromJson(json: JsonObject): MqttAuthConfig {
            return MqttAuthConfig(
                authentication = AuthenticationConfig.fromJson(json.getJsonObject("authentication", JsonObject())),
                authorization = AuthorizationConfig.fromJson(json.getJsonObject("authorization", JsonObject()))
            )
        }
    }
}

/**
 * 认证配置
 */
data class AuthenticationConfig(
    val providers: List<AuthProviderConfig>
) {
    companion object {
        fun fromJson(json: JsonObject): AuthenticationConfig {
            return AuthenticationConfig(
                providers = json.getJsonArray("providers", io.vertx.core.json.JsonArray())
                  .map { AuthProviderConfig.fromJson(it as JsonObject) }
            )
        }
    }
}

/**
 * 认证提供者配置
 */
data class AuthProviderConfig(
    val type: String,
    val config: Map<String, Any>
) {
    companion object {
        fun fromJson(json: JsonObject): AuthProviderConfig {
            return AuthProviderConfig(
              type = json.getString("type", "memory"),
              config = json.getJsonObject("config", JsonObject()).map
            )
        }
    }
}

/**
 * 授权配置
 */
data class AuthorizationConfig(
    val enabled: Boolean,
    val defaultPolicy: String,
    val rules: List<AuthRuleConfig>
) {
    companion object {
        fun fromJson(json: JsonObject): AuthorizationConfig {
            return AuthorizationConfig(
                enabled = json.getBoolean("enabled", false),
                defaultPolicy = json.getString("defaultPolicy", "ALLOW"),
                rules = json.getJsonArray("rules", io.vertx.core.json.JsonArray())
                  .map { AuthRuleConfig.fromJson(it as JsonObject) }
            )
        }
    }
}

/**
 * 授权规则配置
 */
data class AuthRuleConfig(
    val pattern: String,
    val permissions: List<String>,
    val roles: List<String>
) {
    companion object {
        fun fromJson(json: JsonObject): AuthRuleConfig {
            return AuthRuleConfig(
                pattern = json.getString("pattern", ""),
                permissions = json.getJsonArray("permissions", io.vertx.core.json.JsonArray())
                  .map { it.toString() },
                roles = json.getJsonArray("roles", io.vertx.core.json.JsonArray())
                  .map { it.toString() }
            )
        }
    }
}
