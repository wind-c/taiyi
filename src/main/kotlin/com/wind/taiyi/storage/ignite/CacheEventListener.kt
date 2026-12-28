package com.wind.taiyi.storage.ignite

import org.apache.ignite.lang.IgniteAsyncCallback
import org.slf4j.LoggerFactory
import java.util.concurrent.locks.ReentrantLock
import javax.cache.event.CacheEntryEvent
import javax.cache.event.CacheEntryUpdatedListener
import javax.cache.event.EventType
import kotlin.concurrent.withLock


/**
 * Cache event handler interface
 */
interface CacheEventHandler {
    fun handleCreated(cacheName: String, event: CacheEntryEvent<out Any, out Any>)
    fun handleUpdated(cacheName: String, event: CacheEntryEvent<out Any, out Any>)
    fun handleRemoved(cacheName: String, event: CacheEntryEvent<out Any, out Any>)
}

/**
 * Asynchronous cache event listener - supports handling for different caches
 *
 * Events from ALL nodes (including local) are passed to the handler.
 * Each CacheEventHandler is responsible for filtering local events
 * based on its own domain logic (e.g., checking nodeId in SubscriptionRecord).
 */
@IgniteAsyncCallback
class CacheEventListener(
    handler: CacheEventHandler
) : CacheEntryUpdatedListener<Any, Any> {
    private val logger = LoggerFactory.getLogger(CacheEventListener::class.java)
    private val lifecycleLock = ReentrantLock()
    private val callbacksFinished = lifecycleLock.newCondition()
    private val callbackDepth = ThreadLocal<Int>()
    private var accepting = true
    private var activeCallbacks = 0
    private var handler: CacheEventHandler? = handler

    internal fun checkCanClose() {
        val depth = callbackDepth.get()
        if (depth == null) callbackDepth.remove()
        check(depth == null || depth == 0) { "A cache callback cannot drain its own registration" }
    }

    internal fun stopAccepting() {
        lifecycleLock.withLock { accepting = false }
    }

    internal fun awaitCallbacks() {
        checkCanClose()
        lifecycleLock.withLock {
            while (activeCallbacks != 0) callbacksFinished.awaitUninterruptibly()
            handler = null
        }
    }

    override fun onUpdated(events: Iterable<CacheEntryEvent<out Any, out Any>>) {
        val activeHandler = lifecycleLock.withLock {
            if (!accepting) return
            val currentHandler = handler ?: return
            activeCallbacks++
            currentHandler
        }
        callbackDepth.set((callbackDepth.get() ?: 0) + 1)
        try {
            for (event in events) {
                val cacheName = event.source.name
                logger.debug("Received event: {}", event)
                when (event.eventType) {
                    EventType.CREATED -> activeHandler.handleCreated(cacheName, event)
                    EventType.UPDATED -> activeHandler.handleUpdated(cacheName, event)
                    EventType.REMOVED -> activeHandler.handleRemoved(cacheName, event)
                    else -> { /* Ignore other event types */ }
                }
            }
        } catch (e: Exception) {
            if (isIgniteStoppingNoise(e)) {
                logger.debug("Ignoring cache event noise during Ignite shutdown: {}", e.message)
            } else {
                logger.error("Error processing cache events: ${e.message}", e)
            }
        } finally {
            val remainingDepth = (callbackDepth.get() ?: 1) - 1
            if (remainingDepth == 0) callbackDepth.remove() else callbackDepth.set(remainingDepth)
            lifecycleLock.withLock {
                activeCallbacks--
                if (activeCallbacks == 0) callbacksFinished.signalAll()
            }
        }
    }
}

private fun isIgniteStoppingNoise(throwable: Throwable): Boolean {
    var current: Throwable? = throwable
    while (current != null) {
        val message = current.message.orEmpty()
        if (message.contains("grid is stopping", ignoreCase = true) ||
            message.contains("query was cancelled", ignoreCase = true) ||
            message.contains("query was canceled", ignoreCase = true)
        ) {
            return true
        }
        current = current.cause
    }
    return false
}
