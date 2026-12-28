package com.wind.taiyi.common

import io.vertx.core.json.JsonObject
import io.vertx.core.json.JsonArray
import java.io.Serializable
import java.math.BigDecimal
import java.math.BigInteger

/** Stable handler identity recorded with an accepted publication. */
data class DurablePublishHandlerRef(val id: String, val version: Int) : Serializable {
    internal fun validate() {
        require(id.isNotBlank() && id.length <= 128 && id.toByteArray(Charsets.UTF_8).size <= 128) {
            "Durable publish handler id must be nonblank and at most 128 UTF-8 bytes"
        }
        require(version > 0) { "Durable publish handler version must be positive" }
    }
}

/** JSON-only extension state; neither a connection nor a callback belongs in durable work. */
class PublicationExtensions private constructor(
    val schemaVersion: Int,
    val metadataJson: String,
    handlers: List<DurablePublishHandlerRef>
) : Serializable {
    private val handlerPlan = handlers.toList()
    val handlers: List<DurablePublishHandlerRef> get() = handlerPlan.toList()

    fun metadata(): JsonObject = JsonObject(metadataJson)

    /** Recheck values restored by native serialization before accepting or executing durable work. */
    fun validate() {
        require(schemaVersion == SCHEMA_VERSION) { "Unsupported publication extension schema version: $schemaVersion" }
        validateMetadataSize(metadataJson)
        jsonObject(metadata().map, MetadataBudget(), 1)
        validateHandlers(handlerPlan)
    }

    override fun equals(other: Any?): Boolean = other is PublicationExtensions &&
        schemaVersion == other.schemaVersion && metadataJson == other.metadataJson && handlerPlan == other.handlerPlan

    override fun hashCode(): Int = 31 * (31 * schemaVersion + metadataJson.hashCode()) + handlerPlan.hashCode()

    companion object {
        private const val SCHEMA_VERSION = 1
        private const val MAX_METADATA_BYTES = 16 * 1024
        private const val MAX_METADATA_DEPTH = 16
        private const val MAX_METADATA_NODES = 4096
        private const val MAX_HANDLERS = 64
        val EMPTY = PublicationExtensions(SCHEMA_VERSION, "{}", emptyList())

        fun freeze(
            metadata: JsonObject = JsonObject(),
            handlers: List<DurablePublishHandlerRef> = emptyList()
        ): PublicationExtensions {
            val plan = handlers.toList()
            validateHandlers(plan)
            val encoded = jsonObject(metadata.map, MetadataBudget(), 1).encode()
            validateMetadataSize(encoded)
            return PublicationExtensions(SCHEMA_VERSION, encoded, plan)
        }

        private fun validateMetadataSize(encoded: String) {
            require(encoded.length <= MAX_METADATA_BYTES && encoded.toByteArray(Charsets.UTF_8).size <= MAX_METADATA_BYTES) {
                "Publication metadata must not exceed $MAX_METADATA_BYTES UTF-8 bytes"
            }
        }

        private fun validateHandlers(handlers: List<DurablePublishHandlerRef>) {
            require(handlers.size <= MAX_HANDLERS) { "Publication handler plan must not exceed $MAX_HANDLERS handlers" }
            val ids = HashSet<String>()
            handlers.forEach { handler ->
                handler.validate()
                require(ids.add(handler.id)) { "Publication handler plan contains a duplicate id: ${handler.id}" }
            }
        }

        private class MetadataBudget {
            private var nodes = 0
            private var remainingContentBytes = MAX_METADATA_BYTES

            fun visit(depth: Int) {
                require(depth <= MAX_METADATA_DEPTH) { "Publication metadata depth must not exceed $MAX_METADATA_DEPTH" }
                require(++nodes <= MAX_METADATA_NODES) { "Publication metadata must not exceed $MAX_METADATA_NODES nodes" }
            }

            fun consume(text: String) {
                require(text.length <= remainingContentBytes) { "Publication metadata content exceeds its UTF-8 byte allowance" }
                val bytes = text.toByteArray(Charsets.UTF_8).size
                require(bytes <= remainingContentBytes) { "Publication metadata content exceeds its UTF-8 byte allowance" }
                remainingContentBytes -= bytes
            }

            fun consumeNumber(value: Number) {
                val bits = when (value) {
                    is BigInteger -> value.bitLength()
                    is BigDecimal -> value.unscaledValue().bitLength()
                    else -> 0
                }
                // Decimal text needs at least one character per four coefficient bits.
                // Reject oversized coefficients before allocating their decimal representation.
                require(bits / 4 <= remainingContentBytes) { "Publication metadata number exceeds its byte allowance" }
                consume(value.toString())
            }
        }

        private fun jsonObject(values: Map<*, *>, budget: MetadataBudget, depth: Int): JsonObject = JsonObject().also { result ->
            budget.visit(depth)
            values.forEach { entry ->
                val key = entry.key
                require(key is String) { "Publication metadata object keys must be strings" }
                budget.consume(key)
                result.put(key, jsonValue(entry.value, budget, depth + 1))
            }
        }

        private fun jsonArray(values: List<*>, budget: MetadataBudget, depth: Int): JsonArray = JsonArray().also { result ->
            budget.visit(depth)
            values.forEach { result.add(jsonValue(it, budget, depth + 1)) }
        }

        private fun jsonValue(value: Any?, budget: MetadataBudget, depth: Int): Any? = when (value) {
            is JsonObject -> jsonObject(value.map, budget, depth)
            is Map<*, *> -> jsonObject(value, budget, depth)
            is JsonArray -> jsonArray(value.list, budget, depth)
            is List<*> -> jsonArray(value, budget, depth)
            else -> {
                budget.visit(depth)
                when (value) {
                    null -> null.also { budget.consume("null") }
                    is Boolean -> value.also { budget.consume(it.toString()) }
                    is Byte, is Short, is Int, is Long, is BigInteger, is BigDecimal -> value.also { budget.consumeNumber(it as Number) }
                    is String -> value.also(budget::consume)
                    is Float -> value.also {
                        require(it.isFinite()) { "Publication metadata numbers must be finite" }
                        budget.consumeNumber(it)
                    }
                    is Double -> value.also {
                        require(it.isFinite()) { "Publication metadata numbers must be finite" }
                        budget.consumeNumber(it)
                    }
                    else -> throw IllegalArgumentException("Unsupported publication metadata value type: ${value.javaClass.name}")
                }
            }
        }
    }
}
