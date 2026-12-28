package com.wind.taiyi.storage.ignite

import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import io.mockk.verify
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.cache.query.ContinuousQuery
import org.apache.ignite.cache.query.QueryCursor
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import javax.cache.Cache
import javax.cache.event.CacheEntryEvent
import javax.cache.event.EventType

class CacheListenerCloseFailureTest {
    @ParameterizedTest // 原生关闭抛错仍须等待在途回调，封住所有注册，并继续清理其他 cursor。
    @ValueSource(booleans = [false, true])
    fun `failed cursor close drains callbacks and preserves all shutdown failures`(secondCloseFails: Boolean) {
        val ignite = mockk<Ignite>()
        val rules = mockk<IgniteCache<Any, Any>>()
        val actions = mockk<IgniteCache<Any, Any>>()
        val rulesCursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>()
        val actionsCursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>()
        val rulesQuery = slot<ContinuousQuery<Any, Any>>()
        val actionsQuery = slot<ContinuousQuery<Any, Any>>()
        val rulesEvent = createdEvent(rules)
        val actionsEvent = createdEvent(actions)
        val primaryFailure = IllegalStateException("rules cursor close failed")
        val secondaryFailure = IllegalStateException("actions cursor close failed")
        val callbackEntered = CountDownLatch(1)
        val releaseCallback = CountDownLatch(1)
        val closeAttempted = CountDownLatch(1)
        val rulesCallbacks = AtomicInteger()
        val actionsCallbacks = AtomicInteger()
        every { ignite.cache<Any, Any>("RULES") } returns rules
        every { ignite.cache<Any, Any>("ACTION_CONFIGS") } returns actions
        every { rules.name } returns "RULES"
        every { actions.name } returns "ACTION_CONFIGS"
        every { rules.query(capture(rulesQuery)) } returns rulesCursor
        every { actions.query(capture(actionsQuery)) } returns actionsCursor
        every { rulesCursor.close() } answers {
            closeAttempted.countDown()
            throw primaryFailure
        }
        every { actionsCursor.close() } answers {
            if (secondCloseFails) throw secondaryFailure
        }
        val manager = CacheListenerManager(ignite)
        val rulesOwner = manager.registerAsyncListener("RULES", createdHandler {
            rulesCallbacks.incrementAndGet()
            callbackEntered.countDown()
            check(releaseCallback.await(10, TimeUnit.SECONDS))
        })
        manager.registerAsyncListener("ACTION_CONFIGS", createdHandler { actionsCallbacks.incrementAndGet() })
        val executor = Executors.newFixedThreadPool(2)

        try {
            actionsQuery.captured.localListener.onUpdated(listOf(actionsEvent))
            assertEquals(1, actionsCallbacks.get(), "The second listener must work before shutdown")
            val callback = executor.submit { rulesQuery.captured.localListener.onUpdated(listOf(rulesEvent)) }
            assertTrue(callbackEntered.await(5, TimeUnit.SECONDS))
            val stopping = executor.submit { manager.stopAllListeners() }
            assertTrue(closeAttempted.await(5, TimeUnit.SECONDS))

            assertThrows(TimeoutException::class.java) { stopping.get(150, TimeUnit.MILLISECONDS) }
            rulesQuery.captured.localListener.onUpdated(listOf(rulesEvent))
            actionsQuery.captured.localListener.onUpdated(listOf(actionsEvent))
            assertEquals(1, rulesCallbacks.get(), "A closing listener must reject a later callback")
            assertEquals(1, actionsCallbacks.get(), "Other registrations must be sealed before the first one drains")

            releaseCallback.countDown()
            callback.get(5, TimeUnit.SECONDS)
            val failure = requireNotNull(assertThrows(ExecutionException::class.java) {
                stopping.get(5, TimeUnit.SECONDS)
            }.cause)
            val reported = listOfNotNull(failure.cause) + failure.suppressed
            assertTrue(reported.any { generateSequence(it) { cause -> cause.cause }.any { it === primaryFailure } })
            assertEquals(if (secondCloseFails) 1 else 0, failure.suppressed.size)
            if (secondCloseFails) {
                assertTrue(failure.suppressed.any {
                    generateSequence(it) { cause -> cause.cause }.any { it === secondaryFailure }
                }, "The later close failure must remain suppressed on the aggregate")
            }

            assertSame(failure, assertThrows(IllegalStateException::class.java) { manager.stopAllListeners() })
            val ownerFailure = assertThrows(IllegalStateException::class.java) { rulesOwner.close() }
            assertTrue(generateSequence<Throwable>(ownerFailure) { it.cause }.any { it === primaryFailure })
            rulesQuery.captured.localListener.onUpdated(listOf(rulesEvent))
            actionsQuery.captured.localListener.onUpdated(listOf(actionsEvent))
            assertEquals(1, rulesCallbacks.get())
            assertEquals(1, actionsCallbacks.get())
            verify(exactly = 1) { rulesCursor.close() }
            verify(exactly = 1) { actionsCursor.close() }
        } finally {
            releaseCallback.countDown()
            executor.shutdownNow()
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
            val cleanupFailure = runCatching { manager.stopAllListeners() }.exceptionOrNull()
            assertTrue(generateSequence(cleanupFailure) { it.cause }.any { it === primaryFailure },
                "Cleanup must retain the expected native failure")
        }
    }

    private fun createdEvent(cache: IgniteCache<Any, Any>): CacheEntryEvent<Any, Any> = mockk<CacheEntryEvent<Any, Any>>().also {
        every { it.source } returns cache
        every { it.eventType } returns EventType.CREATED
    }

    private fun createdHandler(onCreated: () -> Unit): CacheEventHandler = object : CacheEventHandler {
        override fun handleCreated(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = onCreated()
        override fun handleUpdated(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = Unit
        override fun handleRemoved(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = Unit
    }
}
