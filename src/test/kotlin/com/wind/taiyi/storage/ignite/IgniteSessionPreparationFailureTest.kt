package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.CachedSession
import com.wind.taiyi.storage.SubscriptionRecord
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import javax.cache.CacheException

class IgniteSessionPreparationFailureTest {
    @Test
    fun `session save reports a write failure before returning`() {
        val (storage, cache) = sessionStorage()
        every { cache.put(any(), any()) } throws IgniteException("store unavailable")

        assertThrows(IgniteException::class.java) { storage.saveSession("client", CachedSession()) }
    }

    @Test
    fun `batch session save reports a write failure before returning`() {
        val (storage, cache) = sessionStorage()
        every { cache.putAll(any()) } throws IgniteException("store unavailable")

        assertThrows(IgniteException::class.java) { storage.batchSaveSession(mapOf("client" to CachedSession())) }
    }

    @Test
    fun `failed session removal differs from an absent session`() {
        val (storage, cache) = sessionStorage()
        every { cache.containsKey("failed") } throws IgniteException("store unavailable")
        every { cache.remove("failed") } throws IgniteException("store unavailable")
        every { cache.containsKey("absent") } returns false
        every { cache.remove("absent") } returns false

        assertThrows(IgniteException::class.java) { storage.removeSession("failed") }
        assertFalse(storage.removeSession("absent"))
    }

    @Test
    fun `failed subscription removal propagates to clean session preparation`() {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, SubscriptionRecord>>()
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, SubscriptionRecord>>()) } returns cache
        every { cache.query(any<SqlFieldsQuery>()) } throws CacheException("store unavailable")
        val storage = IgniteSubscriptionStorage(ignite, config("SUBSCRIPTIONS"))

        assertThrows(CacheException::class.java) { storage.removeSubscriptionsByClient("client") }
    }

    private fun sessionStorage(): Pair<IgniteSessionStorage, IgniteCache<String, CachedSession>> {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, CachedSession>>(relaxed = true)
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, CachedSession>>()) } returns cache
        return IgniteSessionStorage(ignite, config("SESSIONS")) to cache
    }

    private fun config(name: String) = CacheConfig.fromJson(JsonObject().put("name", name))
}
