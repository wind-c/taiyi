package com.wind.taiyi.verticles.api

import io.vertx.core.json.JsonObject

private const val MASKED_VALUE = "******"

private val SENSITIVE_KEY_MARKERS = listOf(
    "password",
    "passwd",
    "secret",
    "token",
    "credential",
    "privatekey",
    "private_key",
    "apikey",
    "api_key",
    "accesskey",
    "access_key",
    "authorization",
    "bearer",
    "auth_header"
)

fun maskSensitiveConfig(config: Map<String, String>): Map<String, String> {
    return config.mapValues { (key, value) ->
        when {
            isSensitiveConfigKey(key) -> MASKED_VALUE
            isHeaderContainerKey(key) -> maskHeaderContainer(value)
            else -> value
        }
    }
}

/** A returned mask means to retain this field, rather than store the display value. */
internal fun restoreSensitiveConfig(
    config: Map<String, String>,
    existing: Map<String, String>
): Map<String, String>? {
    return config.mapValues { (key, value) ->
        when {
            isSensitiveConfigKey(key) && value == MASKED_VALUE -> existing[key] ?: return null
            isHeaderContainerKey(key) -> restoreHeaderContainer(value, existing[key]) ?: return null
            else -> value
        }
    }
}

private fun isSensitiveConfigKey(key: String): Boolean {
    val normalized = key.lowercase().replace("-", "_")
    return normalized == "key" ||
        normalized.endsWith("_key") ||
        SENSITIVE_KEY_MARKERS.any { marker -> normalized.contains(marker) }
}

private fun isHeaderContainerKey(key: String): Boolean {
    val normalized = key.lowercase().replace("-", "_")
    return normalized == "headers" || normalized == "header"
}

private fun maskHeaderContainer(raw: String): String {
    val trimmed = raw.trim()
    if (!trimmed.startsWith("{") || !trimmed.endsWith("}")) return raw
    val parsed = runCatching { JsonObject(trimmed) }.getOrNull() ?: return raw
    val masked = JsonObject()
    parsed.fieldNames().forEach { hKey ->
        val hVal = parsed.getValue(hKey)
        if (isSensitiveConfigKey(hKey)) {
            masked.put(hKey, MASKED_VALUE)
        } else {
            masked.put(hKey, hVal)
        }
    }
    return masked.encode()
}

private fun restoreHeaderContainer(raw: String, existingRaw: String?): String? {
    val trimmed = raw.trim()
    if (!trimmed.startsWith("{") || !trimmed.endsWith("}")) return raw
    val parsed = runCatching { JsonObject(trimmed) }.getOrNull() ?: return raw
    val existingObj = existingRaw?.trim()?.takeIf { it.startsWith("{") && it.endsWith("}") }
        ?.let { runCatching { JsonObject(it) }.getOrNull() }
    val restored = JsonObject()
    for (hKey in parsed.fieldNames()) {
        val hVal = parsed.getValue(hKey)
        if (isSensitiveConfigKey(hKey) && hVal == MASKED_VALUE) {
            val prev = existingObj?.getValue(hKey) ?: return null
            restored.put(hKey, prev)
        } else {
            restored.put(hKey, hVal)
        }
    }
    return restored.encode()
}
