package com.wind.taiyi.storage.ignite

import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.cache.query.ContinuousQuery
import org.apache.ignite.cache.query.QueryCursor
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import javax.cache.Cache
import javax.cache.event.CacheEntryEvent
import javax.cache.event.EventType

class CacheListenerManagerTest {
    @Test
    fun `closing a replaced owner handle leaves the current listener active`() {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<Any, Any>>()
        val previousCursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>(relaxed = true)
        val currentCursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>(relaxed = true)
        val queries = mutableListOf<ContinuousQuery<Any, Any>>()
        val previousHandler = mockk<CacheEventHandler>(relaxed = true)
        val currentHandler = mockk<CacheEventHandler>(relaxed = true)
        val event = mockk<CacheEntryEvent<Any, Any>>()
        every { ignite.cache<Any, Any>("RULES") } returns cache
        every { cache.name } returns "RULES"
        every { cache.query(capture(queries)) } returnsMany listOf(previousCursor, currentCursor)
        every { event.source } returns cache
        every { event.eventType } returns EventType.CREATED
        val manager = CacheListenerManager(ignite)

        val previousOwner = manager.registerAsyncListener("RULES", previousHandler)
        val currentOwner = manager.registerAsyncListener("RULES", currentHandler)
        previousOwner.close()
        previousOwner.close()
        queries[0].localListener.onUpdated(listOf(event))
        queries[1].localListener.onUpdated(listOf(event))

        io.mockk.verify(exactly = 1) { previousCursor.close() }
        io.mockk.verify(exactly = 0) { currentCursor.close() }
        io.mockk.verify(exactly = 0) { previousHandler.handleCreated(any(), any()) }
        io.mockk.verify(exactly = 1) { currentHandler.handleCreated("RULES", event) }

        manager.stopListener("RULES")
        currentOwner.close()
        manager.stopAllListeners()
        queries[1].localListener.onUpdated(listOf(event))
        io.mockk.verify(exactly = 1) { currentCursor.close() }
        io.mockk.verify(exactly = 1) { currentHandler.handleCreated("RULES", event) }
    }

    @Test
    fun `stop waits for a registering query and closes its late cursor`() {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<Any, Any>>()
        val cursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>(relaxed = true)
        val queryEntered = CountDownLatch(1)
        val releaseQuery = CountDownLatch(1)
        val stopStarted = CountDownLatch(1)
        val handler = mockk<CacheEventHandler>(relaxed = true)
        every { ignite.cache<Any, Any>("RULES") } returns cache
        every { cache.query(any<ContinuousQuery<Any, Any>>()) } answers {
            queryEntered.countDown()
            check(releaseQuery.await(5, TimeUnit.SECONDS))
            cursor
        }
        val manager = CacheListenerManager(ignite)
        val executor = Executors.newFixedThreadPool(2)
        try {
            val registering = executor.submit<AutoCloseable> { manager.registerAsyncListener("RULES", handler) }
            assertTrue(queryEntered.await(5, TimeUnit.SECONDS))
            val stopping = executor.submit {
                stopStarted.countDown()
                manager.stopAllListeners()
            }
            assertTrue(stopStarted.await(5, TimeUnit.SECONDS))

            assertThrows(TimeoutException::class.java) { stopping.get(200, TimeUnit.MILLISECONDS) }
            releaseQuery.countDown()
            stopping.get(5, TimeUnit.SECONDS)
            val failure = assertThrows(ExecutionException::class.java) { registering.get(5, TimeUnit.SECONDS) }
            assertTrue(failure.cause is IllegalStateException)
            assertThrows(IllegalStateException::class.java) { manager.registerAsyncListener("RULES", handler) }
            io.mockk.verify(exactly = 1) { cursor.close() }
            io.mockk.verify(exactly = 1) { cache.query(any<ContinuousQuery<Any, Any>>()) }
        } finally {
            releaseQuery.countDown()
            executor.shutdownNow()
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
        }
    }

    @Test
    fun `stop waits for an entered cache callback and rejects later callbacks`() {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<Any, Any>>()
        val cursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>()
        val query = slot<ContinuousQuery<Any, Any>>()
        val handler = mockk<CacheEventHandler>(relaxed = true)
        val event = mockk<CacheEntryEvent<Any, Any>>()
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val cursorClosed = CountDownLatch(1)
        val callbacks = AtomicInteger()
        every { ignite.cache<Any, Any>("RULES") } returns cache
        every { cache.name } returns "RULES"
        every { cache.query(capture(query)) } returns cursor
        every { cursor.close() } answers { cursorClosed.countDown() }
        every { event.source } returns cache
        every { event.eventType } returns EventType.CREATED
        every { handler.handleCreated("RULES", event) } answers {
            callbacks.incrementAndGet()
            entered.countDown()
            check(release.await(5, TimeUnit.SECONDS))
        }
        val manager = CacheListenerManager(ignite)
        val executor = Executors.newFixedThreadPool(2)
        manager.registerAsyncListener("RULES", handler)
        try {
            val callback = executor.submit { query.captured.localListener.onUpdated(listOf(event)) }
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            val stopping = executor.submit { manager.stopAllListeners() }
            assertTrue(cursorClosed.await(5, TimeUnit.SECONDS))

            assertThrows(TimeoutException::class.java) { stopping.get(200, TimeUnit.MILLISECONDS) }
            release.countDown()
            callback.get(5, TimeUnit.SECONDS)
            stopping.get(5, TimeUnit.SECONDS)
            query.captured.localListener.onUpdated(listOf(event))

            assertEquals(1, callbacks.get(), "Stopped registrations must not deliver more callbacks")
        } finally {
            release.countDown()
            executor.shutdownNow()
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
        }
    }

    @Test
    fun `continuous query flushes remote mutations immediately and tracks active listener and cursor counts`() {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<Any, Any>>()
        val cursor = mockk<QueryCursor<Cache.Entry<Any, Any>>>(relaxed = true)
        val query = slot<ContinuousQuery<Any, Any>>()
        val handler = mockk<CacheEventHandler>(relaxed = true)
        every { ignite.cache<Any, Any>("CONNECTOR_CONFIGS") } returns cache
        every { cache.query(capture(query)) } returns cursor

        val manager = CacheListenerManager(ignite)
        assertEquals(0, manager.activeListenerCount())
        assertEquals(0, manager.activeCursorCount())

        val handle = manager.registerAsyncListener("CONNECTOR_CONFIGS", handler)
        assertEquals(1, query.captured.pageSize, "ContinuousQuery pageSize must be 1 when timeInterval=0 so remote nodes sync immediately")
        assertEquals(1, manager.activeListenerCount())
        assertEquals(1, manager.activeCursorCount())

        handle.close()
        assertEquals(0, manager.activeListenerCount())
        assertEquals(0, manager.activeCursorCount())
    }
}
