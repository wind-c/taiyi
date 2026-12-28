package com.wind.taiyi.storage.ignite

import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.cache.query.ContinuousQuery
import org.apache.ignite.cache.query.QueryCursor
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import javax.cache.Cache
import javax.cache.event.CacheEntryEvent
import javax.cache.event.EventType

class CacheListenerRegistrationFailureTest {
    @Test // 新 query 创建失败时保留原异常和旧 owner，新注册不能继续投递回调。
    fun `failed query preserves the existing listener and its original failure`() {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<Any, Any>>()
        val cursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>(relaxed = true)
        val queries = mutableListOf<ContinuousQuery<Any, Any>>()
        val previousHandler = CountingHandler()
        val failedHandler = CountingHandler()
        val event = mockk<CacheEntryEvent<Any, Any>>()
        val queryFailure = IllegalStateException("native query creation failed")
        every { ignite.cache<Any, Any>("RULES") } returns cache
        every { cache.name } returns "RULES"
        every { cache.query(capture(queries)) } answers {
            if (queries.size == 1) cursor else throw queryFailure
        }
        every { event.source } returns cache
        every { event.eventType } returns EventType.CREATED
        val manager = CacheListenerManager(ignite)
        val previousOwner = manager.registerAsyncListener("RULES", previousHandler)

        try {
            val thrown = assertThrows(IllegalStateException::class.java) {
                manager.registerAsyncListener("RULES", failedHandler)
            }
            assertSame(queryFailure, thrown)

            queries[0].localListener.onUpdated(listOf(event))
            queries[1].localListener.onUpdated(listOf(event))
            assertEquals(1, previousHandler.created)
            assertEquals(0, failedHandler.created)
            verify(exactly = 0) { cursor.close() }

            manager.stopListener("RULES")
            previousOwner.close()
            queries[0].localListener.onUpdated(listOf(event))
            assertEquals(1, previousHandler.created)
            verify(exactly = 1) { cursor.close() }
        } finally {
            manager.stopAllListeners()
        }
    }

    @ParameterizedTest // 替换中旧 cursor 关闭失败时撤销新注册；两次清理都失败也必须保留主异常和 suppressed。
    @ValueSource(booleans = [false, true])
    fun `failed replacement closes both listeners and preserves cleanup failures`(newCloseFails: Boolean) {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<Any, Any>>()
        val previousCursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>()
        val currentCursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>()
        val queries = mutableListOf<ContinuousQuery<Any, Any>>()
        val previousHandler = CountingHandler()
        val currentHandler = CountingHandler()
        val event = mockk<CacheEntryEvent<Any, Any>>()
        val previousFailure = IllegalStateException("previous native cursor close failed")
        val currentFailure = IllegalStateException("replacement native cursor close failed")
        every { ignite.cache<Any, Any>("RULES") } returns cache
        every { cache.name } returns "RULES"
        every { event.source } returns cache
        every { event.eventType } returns EventType.CREATED
        every { cache.query(capture(queries)) } answers {
            if (queries.size == 1) previousCursor else {
                // Ignite 可以在 query 返回前开始回调，先证明新 listener 确实可接收。
                queries.last().localListener.onUpdated(listOf(event))
                currentCursor
            }
        }
        every { previousCursor.close() } throws previousFailure
        every { currentCursor.close() } answers {
            if (newCloseFails) throw currentFailure
            Unit
        }
        val manager = CacheListenerManager(ignite)
        val previousOwner = manager.registerAsyncListener("RULES", previousHandler)

        try {
            queries[0].localListener.onUpdated(listOf(event))

            val thrown = assertThrows(IllegalStateException::class.java) {
                manager.registerAsyncListener("RULES", currentHandler)
            }

            assertSame(previousFailure, generateSequence<Throwable>(thrown) { it.cause }.last())
            assertEquals(if (newCloseFails) 1 else 0, thrown.suppressed.size)
            if (newCloseFails) {
                assertSame(currentFailure,
                    generateSequence(thrown.suppressed.single()) { it.cause }.last())
            }
            queries[0].localListener.onUpdated(listOf(event))
            queries[1].localListener.onUpdated(listOf(event))
            assertEquals(1, previousHandler.created, "The old listener must stop after its close fails")
            assertEquals(1, currentHandler.created, "The replacement listener must stop after rollback")

            val ownerFailure = assertThrows(IllegalStateException::class.java) { previousOwner.close() }
            assertSame(previousFailure, ownerFailure.cause)
            assertSame(ownerFailure,
                assertThrows(IllegalStateException::class.java) { previousOwner.close() })
            manager.stopListener("RULES")
            manager.stopAllListeners()

            verify(exactly = 1) { previousCursor.close() }
            verify(exactly = 1) { currentCursor.close() }
        } finally {
            manager.stopAllListeners()
        }
    }

    private class CountingHandler : CacheEventHandler {
        var created = 0
            private set

        override fun handleCreated(cacheName: String, event: CacheEntryEvent<out Any, out Any>) {
            created++
        }

        override fun handleUpdated(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = Unit

        override fun handleRemoved(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = Unit
    }
}
