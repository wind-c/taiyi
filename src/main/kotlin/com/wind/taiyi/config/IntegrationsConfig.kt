package com.wind.taiyi.config

import io.vertx.core.json.JsonObject

/**
 * 集成配置
 */
data class IntegrationsConfig(
    val kafka: KafkaConfig,
    val database: DatabaseConfig,
    val redis: RedisConfig
) {
    companion object {
        fun fromJson(json: JsonObject): IntegrationsConfig {
            return IntegrationsConfig(
                kafka = KafkaConfig.fromJson(json.getJsonObject("kafka", JsonObject())),
                database = DatabaseConfig.fromJson(json.getJsonObject("database", JsonObject())),
                redis = RedisConfig.fromJson(json.getJsonObject("redis", JsonObject()))
            )
        }
    }
}

/**
 * Kafka配置
 */
data class KafkaConfig(
    val enabled: Boolean,
    val bootstrapServers: String,
    val topics: KafkaTopicsConfig
) {
    companion object {
        fun fromJson(json: JsonObject): KafkaConfig {
            return KafkaConfig(
              enabled = json.getBoolean("enabled", false),
              bootstrapServers = json.getString("bootstrapServers", "localhost:9092"),
              topics = KafkaTopicsConfig.fromJson(json.getJsonObject("topics", JsonObject()))
            )
        }
    }
}

/**
 * Kafka主题配置
 */
data class KafkaTopicsConfig(
    val sensorData: String,
    val alerts: String
) {
    companion object {
        fun fromJson(json: JsonObject): KafkaTopicsConfig {
            return KafkaTopicsConfig(
              sensorData = json.getString("sensorData", "mqtt.sensor.data"),
              alerts = json.getString("alerts", "mqtt.alerts")
            )
        }
    }
}

/**
 * 数据库配置
 */
data class DatabaseConfig(
    val enabled: Boolean,
    val type: String,
    val url: String,
    val username: String,
    val password: String,
    val maxPoolSize: Int
) {
    companion object {
        fun fromJson(json: JsonObject): DatabaseConfig {
            return DatabaseConfig(
                enabled = json.getBoolean("enabled", false),
                type = json.getString("type", "postgresql"),
                url = json.getString("url", "jdbc:postgresql://localhost:5432/taiyi"),
                username = json.getString("username", "taiyi"),
                password = json.getString("password", "password"),
                maxPoolSize = json.getInteger("maxPoolSize", 10)
            )
        }
    }
}

/**
 * Redis配置
 */
data class RedisConfig(
    val enabled: Boolean,
    val host: String,
    val port: Int,
    val password: String,
    val database: Int,
    val maxPoolSize: Int
) {
    companion object {
        fun fromJson(json: JsonObject): RedisConfig {
            return RedisConfig(
                enabled = json.getBoolean("enabled", false),
                host = json.getString("host", "localhost"),
                port = json.getInteger("port", 6379),
                password = json.getString("password", ""),
                database = json.getInteger("database", 0),
                maxPoolSize = json.getInteger("maxPoolSize", 5)
            )
        }
    }
}
