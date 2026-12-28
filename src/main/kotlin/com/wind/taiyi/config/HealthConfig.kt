package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import java.net.URI
import java.net.URISyntaxException

/**
 * 健康检查配置
 */
data class HealthConfig(
    val enabled: Boolean,
    val path: String,
    val readyPath: String,
    val detailedOutput: Boolean,
    val cacheSeconds: Int,
    val port: Int = 8082,
    val timeoutMs: Int = 3000
) {
    /** Shared semantic checks; disabled health fields are idle. */
    internal fun validationErrors(): List<String> = buildList {
        if (enabled) {
            if (port !in 0..65535) add("health.port must be between 0 and 65535")
            if (timeoutMs <= 0) add("health.timeoutMs must be greater than 0")
            if (cacheSeconds < 0) add("health.cacheSeconds must not be negative")
            val livePathValid = isLiteralPath(path)
            val readyPathValid = isLiteralPath(readyPath)
            if (!livePathValid) add("health.path must be a canonical literal URI path")
            if (!readyPathValid) add("health.readyPath must be a canonical literal URI path")
            fun routeKey(value: String) = if (value == "/") value else value.removeSuffix("/")
            if (livePathValid && readyPathValid && routeKey(path) == routeKey(readyPath)) {
                add("health.path and health.readyPath must not overlap")
            }
        }
    }

    private fun isLiteralPath(value: String): Boolean {
        if (!value.startsWith('/') || value.contains("//") || ':' in value || value.endsWith('*') ||
            value.any { it.code >= 0x80 }) return false
        val uri = try {
            URI(value)
        } catch (_: URISyntaxException) {
            return false
        }
        if (uri.rawPath != value || uri.rawAuthority != null || uri.rawQuery != null || uri.rawFragment != null) return false
        if (value.split('/').any { it == "." || it == ".." }) return false
        var index = 0
        while (index < value.length) {
            if (value[index] == '%') {
                val decoded = value.substring(index + 1, index + 3).toInt(16).toChar()
                if (decoded in 'A'..'Z' || decoded in 'a'..'z' || decoded in '0'..'9' || decoded in "-._~") return false
                index += 3
            } else {
                index++
            }
        }
        return true
    }

    companion object {
        fun fromJson(json: JsonObject): HealthConfig {
            fun integer(field: String, defaultValue: Int): Int {
                val raw = json.getValue(field, defaultValue)
                val message = "health.$field must be an integer within the Int range"
                require(raw is Byte || raw is Short || raw is Int || raw is Long) { message }
                val value = (raw as Number).toLong()
                require(value in Int.MIN_VALUE.toLong()..Int.MAX_VALUE.toLong()) { message }
                return value.toInt()
            }
            return HealthConfig(
                enabled = json.getBoolean("enabled", true),
                path = json.getString("path", "/health"),
                readyPath = json.getString("readyPath", "/ready"),
                detailedOutput = json.getBoolean("detailedOutput", false),
                cacheSeconds = integer("cacheSeconds", 0),
                port = integer("port", 8082),
                timeoutMs = integer("timeoutMs", 3000)
            )
        }
    }
}
