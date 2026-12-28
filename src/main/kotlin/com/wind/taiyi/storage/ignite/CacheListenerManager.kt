package com.wind.taiyi.storage.ignite

import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.cache.query.ContinuousQuery
import org.apache.ignite.cache.query.QueryCursor
import org.slf4j.LoggerFactory
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.atomic.AtomicBoolean

/** Owns CQ registration, callback admission and completion independently of Ignite shutdown. */
class CacheListenerManager(private val ignite: Ignite) {
    private val logger = LoggerFactory.getLogger(CacheListenerManager::class.java)
    private val lifecycleLock = Any()
    private val currentListeners = mutableMapOf<String, Registration>()
    // Include registrations still creating a native cursor and registrations being drained.
    private val registrations = mutableSetOf<Registration>()
    private var stopping: CompletableFuture<Unit>? = null

    fun registerAsyncListener(cacheName: String, eventHandler: CacheEventHandler): AutoCloseable {
        val registration = Registration(cacheName, CacheEventListener(eventHandler), ::removeRegistration)
        synchronized(lifecycleLock) {
            check(stopping == null) { "Cache listener manager is stopped" }
            currentListeners[cacheName]?.checkCanClose()
            registrations.add(registration)
        }

        try {
            val cache: IgniteCache<Any, Any> = ignite.cache(cacheName)
            val query = ContinuousQuery<Any, Any>().apply {
                // pageSize=1 flushes remote cache mutations immediately instead of
                // buffering up to N events indefinitely when timeInterval=0.
                pageSize = 1
                timeInterval = 0
                setLocalListener(registration.listener)
            }
            registration.finishCreation(cache.query(query))
            val previous = synchronized(lifecycleLock) {
                check(stopping == null) { "Cache listener manager is stopped" }
                currentListeners.put(cacheName, registration)
            }
            previous?.close()
            logger.info("Registered async continuous query listener for cache: {}", cacheName)
            return registration
        } catch (failure: Throwable) {
            registration.finishCreation(null)
            val cleanup = runCatching { registration.close() }.exceptionOrNull()
            if (cleanup != null) {
                throw IllegalStateException("Failed to register cache listener for $cacheName", failure).apply {
                    addSuppressed(cleanup)
                }
            }
            throw failure
        }
    }

    fun stopListener(cacheName: String) {
        val registration = synchronized(lifecycleLock) { currentListeners[cacheName] }
        registration?.close()
    }

    fun activeListenerCount(): Int = synchronized(lifecycleLock) { currentListeners.size }

    fun activeCursorCount(): Int = synchronized(lifecycleLock) { registrations.count { it.hasOpenCursor() } }

    internal fun checkCanStop() {
        synchronized(lifecycleLock) { registrations.forEach { it.checkCanClose() } }
    }

    fun stopAllListeners() {
        var ownsStop = false
        val (selected, completion) = synchronized(lifecycleLock) {
            registrations.forEach { it.checkCanClose() }
            val existingStop = stopping
            if (existingStop != null) emptyList<Registration>() to existingStop
            else {
                ownsStop = true
                val stop = CompletableFuture<Unit>()
                stopping = stop
                val selected = registrations.toList()
                selected.forEach { it.listener.stopAccepting() }
                selected to stop
            }
        }
        if (ownsStop) {
            val failures = selected.mapNotNull { registration ->
                runCatching { registration.close() }.exceptionOrNull()
            }
            if (failures.isEmpty()) completion.complete(Unit)
            else completion.completeExceptionally(aggregateFailure("Failed to stop cache listeners", failures))
        }
        awaitCompletion(completion)
    }

    private fun removeRegistration(registration: Registration) {
        synchronized(lifecycleLock) {
            currentListeners.remove(registration.cacheName, registration)
            registrations.remove(registration)
        }
    }

    private class Registration(
        val cacheName: String,
        val listener: CacheEventListener,
        onClosed: (Registration) -> Unit
    ) : AutoCloseable {
        private val creationFinished = CompletableFuture<Unit>()
        private val closing = AtomicBoolean(false)
        private val closed = CompletableFuture<Unit>()
        @Volatile
        private var cursor: QueryCursor<*>? = null
        private var onClosed: ((Registration) -> Unit)? = onClosed

        fun hasOpenCursor(): Boolean = cursor != null

        fun finishCreation(cursor: QueryCursor<*>?) {
            if (!creationFinished.isDone) {
                this.cursor = cursor
                creationFinished.complete(Unit)
            }
        }

        fun checkCanClose() = listener.checkCanClose()

        override fun close() {
            checkCanClose()
            listener.stopAccepting()
            if (closing.compareAndSet(false, true)) {
                awaitCompletion(creationFinished)
                val failures = mutableListOf<Throwable>()
                val nativeCursor = cursor.also { cursor = null }
                runCatching { nativeCursor?.close() }.onFailure { failures.add(it) }
                runCatching { listener.awaitCallbacks() }.onFailure { failures.add(it) }
                val release = onClosed.also { onClosed = null }
                runCatching { release?.invoke(this) }.onFailure { failures.add(it) }
                if (failures.isEmpty()) closed.complete(Unit)
                else closed.completeExceptionally(aggregateFailure("Failed to close cache listener for $cacheName", failures))
            }
            awaitCompletion(closed)
        }
    }
}

private fun awaitCompletion(completion: CompletableFuture<Unit>) {
    try {
        completion.join()
    } catch (failure: CompletionException) {
        throw failure.cause ?: failure
    }
}

private fun aggregateFailure(message: String, failures: List<Throwable>): IllegalStateException =
    IllegalStateException(message, failures.first()).apply {
        failures.drop(1).forEach { addSuppressed(it) }
    }
