package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.ClientRecord
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.lang.IgniteFuture
import org.apache.ignite.lang.IgniteInClosure
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicReference

class IgniteClientStorageBoundaryTest {
    @Test
    fun `getClient returns null only for a successful lookup without a device`() {
        val (storage, cache) = storage()
        every { cache.get("absent-device") } returns null

        assertNull(storage.getClient("absent-device"))
    }

    @Test
    fun `getClient propagates a failed lookup instead of reporting an absent device`() {
        val (storage, cache) = storage()
        val failure = IgniteException("device cache unavailable")
        every { cache.get("failed-device") } throws failure

        val thrown = assertThrows(IgniteException::class.java) { storage.getClient("failed-device") }

        assertSame(failure, thrown)
    }

    @Test
    fun `getAllClients returns an empty list for a successful query without devices`() {
        val (storage, cache) = storage()
        val cursor = mockk<FieldsQueryCursor<List<*>>>()
        every { cache.query(any<SqlFieldsQuery>()) } returns cursor
        every { cursor.all } returns emptyList()

        assertEquals(emptyList<ClientRecord>(), storage.getAllClients())
    }

    @ParameterizedTest
    @ValueSource(strings = ["submission", "materialization"])
    fun `getAllClients propagates query failures instead of returning an empty list`(stage: String) {
        val (storage, cache) = storage()
        val failure = IgniteException("device query unavailable at $stage")
        val cursor = mockk<FieldsQueryCursor<List<*>>>()
        if (stage == "submission") {
            every { cache.query(any<SqlFieldsQuery>()) } throws failure
        } else {
            every { cache.query(any<SqlFieldsQuery>()) } returns cursor
            every { cursor.all } throws failure
        }

        val thrown = assertThrows(IgniteException::class.java) { storage.getAllClients() }

        assertSame(failure, thrown)
    }

    @Test
    fun `getAllClients exposes invalid stored records instead of a successful empty result`() {
        val (storage, cache) = storage()
        val cursor = mockk<FieldsQueryCursor<List<*>>>()
        every { cache.query(any<SqlFieldsQuery>()) } returns cursor
        every { cursor.all } returns listOf(
            listOf("valid-device", true, "node", "sensor", "model", "firmware", 42L, null, 1L),
            listOf("invalid-device", "invalid connected value", "node", "sensor", "model", "firmware", 42L, null, 1L)
        )

        assertThrows(ClassCastException::class.java) { storage.getAllClients() }
    }

    @Test
    fun `saveClient returns success only after the real cache mutation completes`() {
        val (storage, cache) = storage()
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val committed = AtomicReference<ClientRecord>()
        val pending = mockk<IgniteFuture<Void>>(relaxed = true)
        every { cache.putAsync(any(), any()) } answers {
            entered.countDown()
            pending
        }
        every { cache.put(any(), any()) } answers {
            entered.countDown()
            check(release.await(5, TimeUnit.SECONDS))
            committed.set(secondArg())
        }
        val executor = Executors.newSingleThreadExecutor()
        val client = ClientRecord("physical-online", true)
        try {
            val saving = executor.submit(Callable { storage.saveClient(client) })
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            assertThrows(TimeoutException::class.java) { saving.get(150, TimeUnit.MILLISECONDS) }

            release.countDown()
            assertTrue(saving.get(5, TimeUnit.SECONDS))
            assertSame(client, committed.get())
        } finally {
            release.countDown()
            executor.shutdownNow()
        }
    }

    @Test
    fun `saveClient never reports success when the cache mutation fails`() {
        val (storage, cache) = storage()
        val failure = IgniteException("online store unavailable")
        val failed = mockk<IgniteFuture<Void>>()
        every { failed.get() } throws failure
        every { failed.listen(any()) } answers {
            firstArg<IgniteInClosure<IgniteFuture<Void>>>().apply(failed)
        }
        every { cache.putAsync(any(), any()) } returns failed
        every { cache.put(any(), any()) } throws failure

        assertFalse(storage.saveClient(ClientRecord("failed-online", true)))
    }

    private fun storage(): Pair<IgniteClientStorage, IgniteCache<String, ClientRecord>> {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, ClientRecord>>(relaxed = true)
        every { cache.get(any<String>()) } returns null
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, ClientRecord>>()) } returns cache
        return IgniteClientStorage(ignite, CacheConfig.fromJson(JsonObject().put("name", "CLIENTS"))) to cache
    }
}
