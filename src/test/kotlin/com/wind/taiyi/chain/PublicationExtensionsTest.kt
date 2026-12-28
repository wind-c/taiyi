package com.wind.taiyi.chain

import com.wind.taiyi.common.DurablePublishHandlerRef
import com.wind.taiyi.common.PublicationExtensions
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

class PublicationExtensionsTest {
    @Test
    fun `publication admission rejects an object inside tenant metadata instead of serializing its fields`() {
        val metadata = JsonObject().put("tenant", JsonObject().put("id", "tenant-a")
            .put("credentials", TenantCredentials("private-token")))

        assertThrows(IllegalArgumentException::class.java) {
            PublicationExtensions.freeze(metadata)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["metadata-bytes", "metadata-utf8", "metadata-depth", "metadata-nodes", "plan-size",
        "blank-id", "nonpositive-version", "id-utf8", "duplicate-id"])
    fun `durable publication extensions reject metadata or handler plans outside their finite contract`(scenario: String) {
        val metadata = when (scenario) {
            "metadata-bytes" -> JsonObject().put("data", "x".repeat(16_374))
            "metadata-utf8" -> JsonObject().put("data", "文".repeat(5_460))
            "metadata-depth" -> nestedMetadata(17)
            "metadata-nodes" -> JsonObject().put("values", JsonArray(List(4_095) { 0 }))
            else -> JsonObject()
        }
        val handlers = when (scenario) {
            "plan-size" -> List(65) { DurablePublishHandlerRef("handler-$it", 1) }
            "blank-id" -> listOf(DurablePublishHandlerRef(" ", 1))
            "nonpositive-version" -> listOf(DurablePublishHandlerRef("handler", 0))
            "id-utf8" -> listOf(DurablePublishHandlerRef("文".repeat(43), 1))
            "duplicate-id" -> listOf(DurablePublishHandlerRef("handler", 1), DurablePublishHandlerRef("handler", 2))
            else -> emptyList()
        }

        assertThrows(IllegalArgumentException::class.java) {
            PublicationExtensions.freeze(metadata, handlers)
        }
    }

    @Test
    fun `metadata and handler plans accept their exact documented limits`() {
        val atByteLimit = PublicationExtensions.freeze(JsonObject().put("data", "x".repeat(16_373)))
        val atDepthLimit = PublicationExtensions.freeze(nestedMetadata(16))
        val atNodeLimit = PublicationExtensions.freeze(JsonObject().put("values", JsonArray(List(4_094) { 0 })))
        val handlers = List(64) { DurablePublishHandlerRef(if (it == 0) "x".repeat(128) else "handler-$it", 1) }
        val atPlanLimit = PublicationExtensions.freeze(handlers = handlers)
        listOf(atByteLimit, atDepthLimit, atNodeLimit, atPlanLimit).forEach { it.validate() }

        assertEquals(16_384, atByteLimit.metadataJson.toByteArray(Charsets.UTF_8).size)
        assertEquals(nestedMetadata(16), atDepthLimit.metadata())
        assertEquals(4_094, atNodeLimit.metadata().getJsonArray("values").size())
        assertEquals(handlers, atPlanLimit.handlers)
        assertEquals(1, atPlanLimit.schemaVersion)
    }

    @Test
    fun `freezing stops traversing metadata as soon as cumulative content exceeds its byte limit`() {
        var visitedThirdValue = false
        val largeValue = "x".repeat(9_000)
        val metadataEntries = List(3) { index ->
            object : Map.Entry<String, Any> {
                override val key = "entry-$index"
                override val value: Any
                    get() {
                        if (index == 2) visitedThirdValue = true
                        return if (index < 2) largeValue else "last-value"
                    }
            }
        }
        val metadataMap = object : AbstractMap<String, Any>() {
            override val entries: Set<Map.Entry<String, Any>> = object : AbstractSet<Map.Entry<String, Any>>() {
                override val size = metadataEntries.size
                override fun iterator(): Iterator<Map.Entry<String, Any>> = metadataEntries.iterator()
            }
        }
        val metadata = JsonObject(metadataMap)
        assertFalse(visitedThirdValue, "Constructing the input must not traverse its lazy values")

        assertThrows(IllegalArgumentException::class.java) {
            PublicationExtensions.freeze(metadata)
        }

        assertFalse(visitedThirdValue, "The first two values already exceed the complete metadata byte allowance")
    }

    private fun nestedMetadata(depth: Int): JsonObject {
        var metadata = JsonObject()
        repeat(depth - 1) { metadata = JsonObject().put("nested", metadata) }
        return metadata
    }

    private data class TenantCredentials(val token: String)
}
