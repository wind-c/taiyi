package com.wind.taiyi.chain

import com.wind.taiyi.Application
import io.vertx.core.internal.logging.LoggerFactory
import io.vertx.mqtt.messages.MqttMessage
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import kotlin.coroutines.cancellation.CancellationException

/**
 * Message processing responsibility chain, manages handler execution order and flow control
 */
class HandlerChain<T: MqttMessage>(
    private val messageType: MessageType,
    private val defaultHandlers: MutableList<StepHandler<T>> = mutableListOf(),
    private val handlerRegistry: HandlerRegistry = Application.handlerRegistry
) {
    private val logger = LoggerFactory.getLogger(HandlerChain::class.java)

    // Cached effective handler list
    private var cachedHandlers: List<StepHandler<T>>? = null
    // Version number when cached
    private var cachedVersion: Long = -1

    suspend fun execute(context: ChainContext<T>) {
        executeHandlers(context, getEffectiveHandlers(), 0)
    }

    /** Reconstruct a deferred tail from registered handlers without retaining a callback in session state. */
    suspend fun executeAfter(context: ChainContext<T>, handlerClass: Class<out StepHandler<T>>) {
        val handlers = getEffectiveHandlers()
        val index = handlers.indexOfFirst { handlerClass.isInstance(it) }
        require(index >= 0) { "Cannot resume $messageType after missing handler ${handlerClass.simpleName}" }
        executeHandlers(context, handlers, index + 1)
    }

    private suspend fun executeHandlers(context: ChainContext<T>, handlers: List<StepHandler<T>>, startIndex: Int) {
        val message = context.message

        if (context.isTerminated() || context.isDeferred()) {
            logger.debug("Client: ${context.client?.clientId ?: "N/A"} - $messageType message: ${message.messageId()} - Chain stopped before execution")
            return
        }

      // Recursively execute chain nodes
        suspend fun executeNext(index: Int) {
            // Termination condition: reached chain end or processing terminated
            if (index >= handlers.size || context.isTerminated() || context.isDeferred()) {
                log(context)
                return
            }

            val handler = handlers[index]
            context.currentHandlerName = (handler::class.simpleName) // Record current handler

            try {
                // Execute current handler and pass "execute next handler" callback
                handler.handle(context) { executeNext(index + 1) }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.error("Client: ${context.client?.clientId ?: "N/A"} - $messageType message: ${message.messageId()} - Error in handler ${context.currentHandlerName}", e)
                context.terminate()  // Terminate chain on exception
                log(context)
            }
        }

        executeNext(startIndex)
    }

    /**
     * Get effective handler list, using caching mechanism
     */
    private fun getEffectiveHandlers(): List<StepHandler<T>> {
        val currentVersion = handlerRegistry.getVersion(messageType)

        // If version number hasn't changed, use cache
        if (cachedHandlers != null && cachedVersion == currentVersion) {
            return cachedHandlers!!
        }

        // Version number changed, rebuild
        val registeredEntries = handlerRegistry.getRegisteredHandlers<T>(messageType)

        val handlers = if (registeredEntries.isEmpty()) {
            defaultHandlers
        } else {
            buildHandlerList(registeredEntries)
        }

        // Update cache
        cachedHandlers = handlers
        cachedVersion = currentVersion

        return handlers
    }

    /**
     * Build handler list, merge default handlers and registered handlers
     */
    private fun buildHandlerList(registeredEntries: List<HandlerEntry<T>>): List<StepHandler<T>> {
        val effectiveHandlers = defaultHandlers.toMutableList()
        var defaultTail = defaultHandlers.lastOrNull()

        // Group by position and sort by priority
        val firstHandlers = registeredEntries
          .filter { it.position == HandlerPosition.FIRST }
          .sortedByDescending { it.priority }

        val beforeAuthHandlers = registeredEntries
          .filter { it.position == HandlerPosition.BEFORE_AUTH }
          .sortedByDescending { it.priority }

        val replaceAuthHandlers = registeredEntries
          .filter { it.position == HandlerPosition.REPLACE_AUTH }
          .sortedByDescending { it.priority }

        val afterAuthHandlers = registeredEntries
          .filter { it.position == HandlerPosition.AFTER_AUTH }
          .sortedByDescending { it.priority }

        val beforeLastHandlers = registeredEntries
          .filter { it.position == HandlerPosition.BEFORE_LAST }
          .sortedByDescending { it.priority }

        val lastHandlers = registeredEntries
          .filter { it.position == HandlerPosition.LAST }
          .sortedByDescending { it.priority }

        // Apply FIRST position handlers (insert to head in reverse order)
        firstHandlers.reversed().forEach { entry ->
            effectiveHandlers.add(0, entry.handler)
        }

        // Apply BEFORE_AUTH position handlers
        val authIndex = effectiveHandlers.indexOfFirst { it is AuthHandler }
        if (authIndex >= 0) {
            beforeAuthHandlers.reversed().forEach { entry ->
                effectiveHandlers.add(authIndex, entry.handler)
            }
        }

        // Apply REPLACE_AUTH position handlers (only use highest priority)
        replaceAuthHandlers.firstOrNull()?.let { entry ->
            val replaceIndex = effectiveHandlers.indexOfFirst { it is AuthHandler }
            if (replaceIndex >= 0) {
                if (effectiveHandlers[replaceIndex] === defaultTail) defaultTail = entry.handler
                effectiveHandlers[replaceIndex] = entry.handler
            }
        }

        // Apply AFTER_AUTH position handlers
        val authIndexAfter = effectiveHandlers.indexOfFirst { it is AuthHandler }
        if (authIndexAfter >= 0) {
            afterAuthHandlers.forEach { entry ->
                effectiveHandlers.add(authIndexAfter + 1, entry.handler)
            }
        }

        // Built-in control work may need to complete before the protocol ACK.
        val (beforeDefaultTail, afterDefaultTail) = lastHandlers.partition { it.handler.runsBeforeDefaultTail }
        if (beforeDefaultTail.isNotEmpty()) {
            val tailIndex = effectiveHandlers.indexOfLast { it === defaultTail }
            val insertionIndex = if (tailIndex < 0) effectiveHandlers.size else tailIndex
            effectiveHandlers.addAll(insertionIndex, beforeDefaultTail.map { it.handler })
        }

        // Apply BEFORE_LAST position handlers
        beforeLastHandlers.reversed().forEach { entry ->
            effectiveHandlers.add(entry.handler)
        }

        // Apply LAST position handlers
        afterDefaultTail.forEach { entry ->
            effectiveHandlers.add(entry.handler)
        }

        return effectiveHandlers
    }

    // Log chain execution completion
    // 热路径：每条消息都会走到这里。原实现为 INFO 且无条件构造字符串，
    // 在高吞吐场景下日志 I/O 本身成为瓶颈，降级为 DEBUG 并惰性求值。
    private fun log(context: ChainContext<T>) {
        if (!logger.isDebugEnabled) return

        val msg = context.message
        val clientId = context.client?.clientId ?: "N/A"
        val logContent = if (context.isTerminated()) {
            "Chain terminated at handler '${context.currentHandlerName}'"
        } else if (context.isDeferred()) {
            "Chain deferred at handler '${context.currentHandlerName}'"
        } else {
            // Add topic info for Subscribe/Unsubscribe messages
            val extraInfo = when (msg) {
                is MqttSubscribeMessage -> msg.topicSubscriptions()?.joinToString(",") { it.topicName() }?.let { " ($it)" } ?: ""
                is MqttUnsubscribeMessage -> msg.topics()?.joinToString(",")?.let { " ($it)" } ?: ""
                else -> ""
            }
            "Chain completed successfully$extraInfo"
        }
        logger.debug("Client: $clientId - $messageType message: ${msg.messageId()} - $logContent")
    }

    /**
     * Add handler at chain head
     */
    fun addFirst(handler: StepHandler<T>): HandlerChain<T> {
        defaultHandlers.add(0, handler)
        return this
    }

    /**
     * Add handler at chain tail
     */
    fun addLast(handler: StepHandler<T>): HandlerChain<T> {
        defaultHandlers.add(handler)
        return this
    }

    /**
     * Insert handler at specified position
     */
    fun addAt(index: Int, handler: StepHandler<T>): HandlerChain<T> {
        defaultHandlers.add(index, handler)
        return this
    }

    /**
     * Insert before specified handler
     */
    fun addBefore(targetHandlerClass: Class<out StepHandler<T>>, handler: StepHandler<T>): HandlerChain<T> {
        val index = defaultHandlers.indexOfFirst { it::class.java == targetHandlerClass }
        if (index >= 0) {
            defaultHandlers.add(index, handler)
        } else {
            defaultHandlers.add(handler)
        }
        return this
    }

    /**
     * Insert after specified handler
     */
    fun addAfter(targetHandlerClass: Class<out StepHandler<T>>, handler: StepHandler<T>): HandlerChain<T> {
        val index = defaultHandlers.indexOfFirst { it::class.java == targetHandlerClass }
        if (index >= 0) {
            defaultHandlers.add(index + 1, handler)
        } else {
            defaultHandlers.add(handler)
        }
        return this
    }

    /**
     * Remove specified handler
     */
    fun remove(handlerClass: Class<out StepHandler<T>>): HandlerChain<T> {
        defaultHandlers.removeIf { it::class.java == handlerClass }
        return this
    }

    /**
     * Replace handler at specified position
     */
    fun replace(index: Int, handler: StepHandler<T>): HandlerChain<T> {
        defaultHandlers[index] = handler
        return this
    }

    /**
     * Replace specified handler
     */
    fun replace(targetHandlerClass: Class<out StepHandler<T>>, handler: StepHandler<T>): HandlerChain<T> {
        val index = defaultHandlers.indexOfFirst { it::class.java == targetHandlerClass }
        if (index >= 0) {
            defaultHandlers[index] = handler
        }
        return this
    }

    /**
     * Replace authentication handler
     */
    fun replaceAuthHandler(handler: StepHandler<T>): HandlerChain<T> {
        val index = defaultHandlers.indexOfFirst { it is AuthHandler }
        if (index >= 0) {
            defaultHandlers[index] = handler
        }
        return this
    }

    /**
     * Insert before Auth handler, not inserted if Auth handler does not exist
     */
    fun addAuthBefore(handler: StepHandler<T>): HandlerChain<T> {
        val index = defaultHandlers.indexOfFirst { it is AuthHandler }
        if (index >= 0) {
            defaultHandlers.add(index, handler)
        }
        return this
    }

    /**
     * Insert after Auth handler, not inserted if Auth handler does not exist
     */
    fun addAuthAfter(handler: StepHandler<T>): HandlerChain<T> {
        val index = defaultHandlers.indexOfFirst { it is AuthHandler }
        if (index >= 0) {
            defaultHandlers.add(index + 1, handler)
        }
        return this
    }
}
