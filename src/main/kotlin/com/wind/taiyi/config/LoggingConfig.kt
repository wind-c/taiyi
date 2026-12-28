package com.wind.taiyi.config

import io.vertx.core.json.JsonObject

/**
 * 日志配置
 */
data class LoggingConfig(
    val level: LogLevelConfig,
    val appenders: AppendersConfig
) {
    companion object {
        fun fromJson(json: JsonObject): LoggingConfig {
            return LoggingConfig(
                level = LogLevelConfig.fromJson(json.getJsonObject("level", JsonObject())),
                appenders = AppendersConfig.fromJson(json.getJsonObject("appenders", JsonObject()))
            )
        }
    }
}

/**
 * 日志级别配置
 */
data class LogLevelConfig(
    val root: String,
    val taiyiPackage: String,
    val vertx: String,
    val ignite: String,
    val camel: String,
    val micrometer: String
) {
    companion object {
        fun fromJson(json: JsonObject): LogLevelConfig {
            return LogLevelConfig(
                root = json.getString("root", "WARN"),
                taiyiPackage = json.getString("com.wind.taiyi", "INFO"),
                vertx = json.getString("io.vertx", "WARN"),
                ignite = json.getString("org.apache.ignite", "ERROR"),
                camel = json.getString("org.apache.camel", "WARN"),
                micrometer = json.getString("io.micrometer", "WARN")
            )
        }
    }
}

/**
 * 日志输出器配置
 */
data class AppendersConfig(
    val console: ConsoleAppenderConfig,
    val file: FileAppenderConfig,
    val async: AsyncAppenderConfig
) {
    companion object {
        fun fromJson(json: JsonObject): AppendersConfig {
            return AppendersConfig(
                console = ConsoleAppenderConfig.fromJson(json.getJsonObject("console", JsonObject())),
                file = FileAppenderConfig.fromJson(json.getJsonObject("file", JsonObject())),
                async = AsyncAppenderConfig.fromJson(json.getJsonObject("async", JsonObject()))
            )
        }
    }
}

/**
 * 控制台输出器配置
 */
data class ConsoleAppenderConfig(
  val enabled: Boolean,
  val pattern: String
) {
    companion object {
        fun fromJson(json: JsonObject): ConsoleAppenderConfig {
            return ConsoleAppenderConfig(
                enabled = json.getBoolean("enabled", true),
                pattern = json.getString("pattern", "%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n")
            )
        }
    }
}

/**
 * 文件输出器配置
 */
data class FileAppenderConfig(
    val enabled: Boolean,
    val path: String,
    val maxFileSize: String,
    val maxHistory: Int,
    val totalSizeCap: String,
    val pattern: String
) {
    companion object {
        fun fromJson(json: JsonObject): FileAppenderConfig {
            return FileAppenderConfig(
                enabled = json.getBoolean("enabled", true),
                path = json.getString("path", "logs/taiyi-mqtt-broker.log"),
                maxFileSize = json.getString("maxFileSize", "100MB"),
                maxHistory = json.getInteger("maxHistory", 30),
                totalSizeCap = json.getString("totalSizeCap", "2GB"),
                pattern = json.getString("pattern", "%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n")
            )
        }
    }
}

/**
 * 异步输出器配置
 */
data class AsyncAppenderConfig(
    val enabled: Boolean,
    val queueSize: Int,
    val discardingThreshold: Int,
    val includeCallerData: Boolean,
    val neverBlock: Boolean
) {
    companion object {
        fun fromJson(json: JsonObject): AsyncAppenderConfig {
            return AsyncAppenderConfig(
                enabled = json.getBoolean("enabled", true),
                queueSize = json.getInteger("queueSize", 16384),
                discardingThreshold = json.getInteger("discardingThreshold", 0),
                includeCallerData = json.getBoolean("includeCallerData", false),
                neverBlock = json.getBoolean("neverBlock", true)
            )
        }
    }
}
