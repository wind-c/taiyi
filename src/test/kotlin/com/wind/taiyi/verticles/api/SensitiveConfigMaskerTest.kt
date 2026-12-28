package com.wind.taiyi.verticles.api

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test

class SensitiveConfigMaskerTest {

    @Test
    fun `masks top-level authorization and bearer fields and restores on masked update`() {
        val original = mapOf(
            "url" to "https://hooks.example.com/events",
            "authorization" to "Bearer secret-jwt-123",
            "bearer" to "raw-bearer-456"
        )

        val masked = maskSensitiveConfig(original)
        assertEquals("https://hooks.example.com/events", masked["url"])
        assertEquals("******", masked["authorization"])
        assertEquals("******", masked["bearer"])

        val restored = restoreSensitiveConfig(masked, original)
        assertEquals(original, restored)
    }

    @Test
    fun `masks sensitive entries inside json headers string while preserving non-sensitive headers`() {
        val headersJson = JsonObject()
            .put("Authorization", "Bearer top-secret-token")
            .put("X-Api-Key", "api-key-999")
            .put("Accept", "application/json")
            .encode()
        val original = mapOf(
            "url" to "https://hooks.example.com/events",
            "headers" to headersJson
        )

        val masked = maskSensitiveConfig(original)
        val maskedHeadersStr = requireNotNull(masked["headers"])
        assertFalse(maskedHeadersStr.contains("top-secret-token"), "Bearer token must not leak in masked headers")
        assertFalse(maskedHeadersStr.contains("api-key-999"), "API key must not leak in masked headers")
        val maskedHeaders = JsonObject(maskedHeadersStr)
        assertEquals("******", maskedHeaders.getString("Authorization"))
        assertEquals("******", maskedHeaders.getString("X-Api-Key"))
        assertEquals("application/json", maskedHeaders.getString("Accept"))

        // Round-trip restore when user edits an unrelated header and sends back masked secrets
        val editedHeaders = maskedHeaders.copy().put("Accept", "text/plain").encode()
        val restored = restoreSensitiveConfig(
            mapOf("url" to "https://hooks.example.com/events", "headers" to editedHeaders),
            original
        )
        assertNotNull(restored)
        val restoredHeaders = JsonObject(restored!!["headers"])
        assertEquals("Bearer top-secret-token", restoredHeaders.getString("Authorization"))
        assertEquals("api-key-999", restoredHeaders.getString("X-Api-Key"))
        assertEquals("text/plain", restoredHeaders.getString("Accept"))

        // Masked header without an existing secret must be rejected
        val missingRestore = restoreSensitiveConfig(
            mapOf("headers" to JsonObject().put("Authorization", "******").encode()),
            emptyMap()
        )
        assertNull(missingRestore, "Masked header without existing stored secret must fail validation")
    }
}
