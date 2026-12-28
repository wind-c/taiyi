package com.wind.taiyi.chain

import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.common.DurablePublishHandlerRef
import io.vertx.mqtt.messages.MqttMessage
import io.vertx.mqtt.messages.MqttPublishMessage
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong

/**
 * Handler registry, supports registration/unregistration and version tracking by message type
 */
class HandlerRegistry {

    private data class DurableHandlerEntry(val handler: DurablePublishHandler, val priority: Int)
    private val durablePublishHandlers = linkedMapOf<DurablePublishHandlerRef, DurableHandlerEntry>()
    private val activeDurablePublishHandlers = linkedMapOf<String, DurablePublishHandlerRef>()

    @Synchronized
    fun registerPublishAdmission(
        handler: StepHandler<MqttPublishMessage>,
        position: HandlerPosition = HandlerPosition.AFTER_AUTH,
        priority: Int = 0
    ) {
        require(position in setOf(HandlerPosition.FIRST, HandlerPosition.BEFORE_AUTH,
            HandlerPosition.REPLACE_AUTH, HandlerPosition.AFTER_AUTH)) { "Publish admission must run before durable acceptance" }
        require(position != HandlerPosition.REPLACE_AUTH || handler is AuthHandler) { "An auth replacement must implement AuthHandler" }
        val handlers = registeredHandlers.getOrPut(MessageType.PUBLISH) { CopyOnWriteArrayList() }
        handlers.add(HandlerEntry(handler, position, priority, publishAdmission = true))
        incrementVersion(MessageType.PUBLISH)
    }

    @Synchronized
    fun registerDurablePublishHandler(handler: DurablePublishHandler, priority: Int = 0) {
        val reference = DurablePublishHandlerRef(handler.id, handler.version)
        reference.validate()
        require(reference !in durablePublishHandlers) { "Durable publish handler ${reference.id} version ${reference.version} is already registered" }
        durablePublishHandlers[reference] = DurableHandlerEntry(handler, priority)
        activeDurablePublishHandlers[reference.id] = reference
        incrementVersion(MessageType.PUBLISH)
    }

    @Synchronized
    fun unregisterDurablePublishHandler(id: String, version: Int): Boolean {
        val reference = DurablePublishHandlerRef(id, version)
        if (durablePublishHandlers.remove(reference) == null) return false
        if (activeDurablePublishHandlers[id] == reference) activeDurablePublishHandlers.remove(id)
        incrementVersion(MessageType.PUBLISH)
        return true
    }

    @Synchronized
    fun hasPublishExtensions(): Boolean =
        !registeredHandlers[MessageType.PUBLISH].isNullOrEmpty() || activeDurablePublishHandlers.isNotEmpty()

    @Synchronized
    fun requireDurablePublishCompatible() {
        check(registeredHandlers[MessageType.PUBLISH].orEmpty().all { it.publishAdmission }) {
            "QoS 2 publish handlers must declare admission or register a durable handler"
        }
    }

    @Synchronized
    fun freezePublishExtensions(
        context: ChainContext<MqttPublishMessage>,
        expectedVersion: Long
    ): PublicationExtensions {
        check(getVersion(MessageType.PUBLISH) == expectedVersion) { "Publish handler registry changed during admission" }
        requireDurablePublishCompatible()
        val plan = activeDurablePublishHandlers.values.sortedByDescending {
            checkNotNull(durablePublishHandlers[it]).priority
        }
        return PublicationExtensions.freeze(context.publicationMetadata(), plan)
    }

    suspend fun executeDurablePublishHandlers(context: DurablePublishContext) {
        context.extensions.validate()
        val handlers = synchronized(this) {
            context.extensions.handlers.map { ref ->
                checkNotNull(durablePublishHandlers[ref]) { "Missing durable publish handler ${ref.id} version ${ref.version}" }.handler
            }
        }
        handlers.forEach { handler ->
            handler.handle(DurablePublishContext(context.publicationId, context.sourceClientId,
                context.publication.copy(payload = context.publication.payload.copyOf(),
                    properties = context.publication.properties?.copy()), context.extensions))
        }
    }

    private val registeredHandlers = ConcurrentHashMap<MessageType, CopyOnWriteArrayList<HandlerEntry<*>>>()

    // Independent version number for each message type
    private val versions = ConcurrentHashMap<MessageType, AtomicLong>()

    /**
     * Register handler
     */
    @Synchronized
    fun <T: MqttMessage> register(
        messageType: MessageType,
        handler: StepHandler<T>,
        position: HandlerPosition = HandlerPosition.LAST,
        priority: Int = 0
    ) {
        val handlers = registeredHandlers.getOrPut(messageType) { CopyOnWriteArrayList() }
        handlers.add(HandlerEntry(handler, position, priority))
        // Increment version number for this message type
        incrementVersion(messageType)
    }

    /**
     * Unregister handler
     */
    @Synchronized
    fun <T: MqttMessage> unregister(messageType: MessageType, handler: StepHandler<T>): Boolean {
        val handlers = registeredHandlers[messageType] ?: return false

        val removed = synchronized(handlers) {
            handlers.removeIf { it.handler === handler }
        }

        if (removed) {
            // Increment version number for this message type
            incrementVersion(messageType)
        }

        return removed
    }

    /**
     * Unregister all handlers at specified position
     */
    @Synchronized
    fun unregisterByPosition(messageType: MessageType, position: HandlerPosition): Int {
        val handlers = registeredHandlers[messageType] ?: return 0

        val count = synchronized(handlers) {
            val sizeBefore = handlers.size
            handlers.removeIf { it.position == position }
            sizeBefore - handlers.size
        }

        if (count > 0) {
            incrementVersion(messageType)
        }

        return count
    }

    /**
     * Get current version number for specified message type
     */
    @Synchronized
    fun getVersion(messageType: MessageType): Long {
        return versions.getOrPut(messageType) { AtomicLong(0) }.get()
    }

    /**
     * Increment version number for specified message type
     */
    private fun incrementVersion(messageType: MessageType) {
        versions.getOrPut(messageType) { AtomicLong(0) }.incrementAndGet()
    }

    @Suppress("UNCHECKED_CAST")
    @Synchronized
    fun <T: MqttMessage> getRegisteredHandlers(messageType: MessageType): List<HandlerEntry<T>> {
        return registeredHandlers[messageType]?.toList() as? List<HandlerEntry<T>> ?: emptyList()
    }

    /**
     * Clear handlers of specified type
     */
    @Synchronized
    fun clear(messageType: MessageType) {
        registeredHandlers[messageType]?.clear()
        if (messageType == MessageType.PUBLISH) {
            durablePublishHandlers.clear()
            activeDurablePublishHandlers.clear()
        }
        incrementVersion(messageType)
    }

    /**
     * Clear all handlers
     */
    @Synchronized
    fun clearAll() {
        val messageTypes = registeredHandlers.keys.toMutableSet()
        if (durablePublishHandlers.isNotEmpty()) messageTypes.add(MessageType.PUBLISH)
        durablePublishHandlers.clear()
        activeDurablePublishHandlers.clear()
        messageTypes.forEach { messageType ->
            registeredHandlers[messageType]?.clear()
            incrementVersion(messageType)
        }
    }
}

/**
 * Handler wrapper class
 */
data class HandlerEntry<T: MqttMessage>(
  val handler: StepHandler<T>,
  val position: HandlerPosition,
  val priority: Int = 0,
  internal val publishAdmission: Boolean = false
)

/**
 * Handler position enumeration
 */
enum class HandlerPosition {
    FIRST,           // Chain head
    BEFORE_AUTH,     // Before authentication handler
    REPLACE_AUTH,    // Replace authentication handler
    AFTER_AUTH,      // After authentication handler
    BEFORE_LAST,     // Before chain tail
    LAST             // Chain tail
}

enum class MessageType(val displayName: String) {
    PUBLISH("Publish"),
    SUBSCRIBE("Subscribe"),
    UNSUBSCRIBE("Unsubscribe"),
    CONNECT("Connect");

    override fun toString(): String = displayName

    // Find enum constant by displayName
    companion object {
        fun fromDisplayName(name: String): MessageType? {
            return MessageType.entries.find { it.displayName == name }
        }
    }
}
