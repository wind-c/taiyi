package com.wind.taiyi.chain

import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.PublicationExtensions
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttMessage
import java.util.concurrent.atomic.AtomicReference

enum class ChainDisposition { ACTIVE, DEFERRED, TERMINATED }

/**
 * Message processing context class, responsible for:
 * 1. Storing intermediate results during processing
 * 2. Tracking current execution node
 * 3. Providing chain execution cancellation capability
 */
open class ChainContext<T: MqttMessage> (
    val client: MqttClient?,
    val message: T
) {
    // Chain execution cancellation flag
    private val state = AtomicReference(ChainDisposition.ACTIVE)
    // Intermediate result storage
    private val attributes = mutableMapOf<String, Any>()
    private var publicationExtensions = PublicationExtensions.EMPTY
    // Execution status tracking
    var currentHandlerName: String? = null


    // Set attribute
    fun setAttribute(key: String, value: Any) {
        attributes[key] = value
    }

    // Get attribute
    @Suppress("UNCHECKED_CAST")
    fun <V> getAttribute(key: String): V? = attributes[key] as V?

    fun setPublicationMetadata(metadata: JsonObject) {
        publicationExtensions = PublicationExtensions.freeze(metadata)
    }

    fun publicationMetadata(): JsonObject = publicationExtensions.metadata()

    /** Copy live metadata without carrying a deferred or terminated execution state. */
    internal fun copyAttributesTo(target: ChainContext<*>) {
        target.attributes.putAll(attributes)
        target.publicationExtensions = publicationExtensions
    }

    // Terminate processing chain
    fun terminate() {
        state.set(ChainDisposition.TERMINATED)
    }

    /** Successfully accepted work can defer the remaining handlers until a later protocol step. */
    fun defer() {
        state.compareAndSet(ChainDisposition.ACTIVE, ChainDisposition.DEFERRED)
    }

    fun isTerminated() = state.get() == ChainDisposition.TERMINATED

    fun isDeferred() = state.get() == ChainDisposition.DEFERRED
}
