package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.AuthDataManager
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.PublishAclRule
import com.wind.taiyi.storage.SubscribeAclRule
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.lang.IgniteFuture
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.TimeUnit
import javax.cache.processor.EntryProcessor
import kotlinx.coroutines.runBlocking
import javax.cache.CacheException

class IgniteAuthWriteBoundaryTest {
    @Test
    fun `saving user returns after cache mutation and preserves existing creation time`() {
        val fixture = cacheFixture<LoginAuthRecord>()
        val oldUser = LoginAuthRecord("operator", "old-hash", createdAt = 100, id = "user-id")
        val committed = mutableMapOf("user-id" to oldUser)
        every { fixture.cache.get(any()) } answers { committed[firstArg<String>()] }
        every { fixture.cache.put(any(), any()) } answers {
            committed[firstArg<String>()] = secondArg()
        }
        // Async admission alone has no visible mutation. An adapter that chooses
        // the async API must wait for completion before reporting success.
        every { fixture.cache.putAsync(any(), any()) } answers {
            val key = firstArg<String>()
            val value = secondArg<LoginAuthRecord>()
            mockk<IgniteFuture<Void>>().also { pending ->
                every { pending.get() } answers {
                    committed[key] = value
                    null
                }
            }
        }
        val storage = IgniteLoginAuthStorage(fixture.ignite, config)
        val updated = LoginAuthRecord("operator", "new-hash", isActive = false,
            createdAt = 900, lastLoginAt = 800, id = "user-id")

        storage.saveUser(updated)

        assertEquals(LoginAuthRecord("operator", "new-hash", isActive = false,
            createdAt = 100, lastLoginAt = 800, id = "user-id"), committed["user-id"],
            "A returned save must expose the committed update, including the original creation time")
    }

    @Test
    fun `failed user write propagates its storage failure`() {
        val fixture = cacheFixture<LoginAuthRecord>()
        val failure = CacheException("login cache unavailable")
        every { fixture.cache.get(any()) } returns null
        every { fixture.cache.put(any(), any()) } throws failure
        every { fixture.cache.putAsync(any(), any()) } throws failure
        val storage = IgniteLoginAuthStorage(fixture.ignite, config)

        val thrown = assertThrows(CacheException::class.java) {
            storage.saveUser(LoginAuthRecord("operator", "hash", id = "user-id"))
        }

        assertSame(failure, thrown)
    }

    @Test
    fun `conditional password replacement propagates an unknown native commit outcome without retrying`() {
        val fixture = cacheFixture<LoginAuthRecord>()
        val noRetries = mockk<IgniteCache<String, LoginAuthRecord>>()
        val failure = CacheException("password upgrade commit outcome unknown")
        every { fixture.cache.withNoRetries() } returns noRetries
        every { noRetries.invoke(any<String>(), any<EntryProcessor<String, LoginAuthRecord, Boolean>>(), *anyVararg()) } throws failure
        val storage = IgniteLoginAuthStorage(fixture.ignite, config)

        val thrown = assertThrows(CacheException::class.java) {
            storage.replacePasswordIfUnchanged(LoginAuthRecord("operator", "legacy-hash", id = "user-id"), "upgraded-hash")
        }

        assertSame(failure, thrown)
        verify(exactly = 1) {
            noRetries.invoke(any<String>(), any<EntryProcessor<String, LoginAuthRecord, Boolean>>(), *anyVararg())
        }
    }

    @Test
    fun `domain deactivation preserves a password upgraded after its initial user read`() = runBlocking {
        val fixture = cacheFixture<LoginAuthRecord>()
        var committed = LoginAuthRecord("operator", "legacy-hash", createdAt = 100, id = "user-id")
        every { fixture.cache.get(any()) } answers { committed }
        every { fixture.cache.put(any(), any()) } answers { committed = secondArg() }
        every { fixture.cache.query(any<SqlFieldsQuery>()) } answers {
            val query = firstArg<SqlFieldsQuery>()
            val rows = if (query.sql.startsWith("SELECT")) {
                val read = committed
                // The authentication worker commits its upgrade after this read,
                // before the deactivation worker starts its mutation.
                committed = committed.copy(password = "upgraded-hash")
                listOf(listOf(read.id, read))
            } else {
                assertTrue(query.sql.startsWith("UPDATE") && query.sql.contains("isActive = false"))
                committed = committed.copy(isActive = false)
                listOf(listOf(1L))
            }
            mockk<FieldsQueryCursor<List<*>>>().also { cursor ->
                every { cursor.all } returns rows
                every { cursor.close() } returns Unit
            }
        }
        val storage = IgniteLoginAuthStorage(fixture.ignite, config)
        val storageManager = mockk<StorageManager>()
        every { storageManager.loginAuthStorage } returns storage

        val deactivated = AuthDataManager(storageManager).deactivateUser("operator")

        assertTrue(deactivated)
        assertEquals(LoginAuthRecord("operator", "upgraded-hash", isActive = false,
            createdAt = 100, id = "user-id"), committed)
    }

    @Test
    fun `failed publish ACL write propagates its storage failure`() {
        val fixture = cacheFixture<PublishAclRule>()
        val failure = IgniteException("publish ACL cache unavailable")
        every { fixture.cache.put(any(), any()) } throws failure
        val storage = IgnitePublishAclStorage(fixture.ignite, config)

        val thrown = assertThrows(IgniteException::class.java) {
            storage.saveAclRule(PublishAclRule("client", "sensors/#", true))
        }

        assertSame(failure, thrown)
    }

    @Test
    fun `failed subscribe ACL write propagates its storage failure`() {
        val fixture = cacheFixture<SubscribeAclRule>()
        val failure = IgniteException("subscribe ACL cache unavailable")
        every { fixture.cache.put(any(), any()) } throws failure
        val storage = IgniteSubscribeAclStorage(fixture.ignite, config)

        val thrown = assertThrows(IgniteException::class.java) {
            storage.saveAclRule(SubscribeAclRule("client", "sensors/#", true))
        }

        assertSame(failure, thrown)
    }

    private fun <T : Any> cacheFixture(): CacheFixture<T> {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, T>>(relaxed = true)
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, T>>()) } answers {
            val actualConfiguration = firstArg<CacheConfiguration<String, T>>()
            every { cache.getConfiguration(any<Class<CacheConfiguration<String, T>>>()) } returns actualConfiguration
            cache
        }
        val creationLock = mockk<IgniteLock>()
        every { ignite.reentrantLock(any(), any(), any(), any()) } returns creationLock
        every { creationLock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
        every { creationLock.unlock() } returns Unit
        return CacheFixture(ignite, cache)
    }

    private data class CacheFixture<T>(val ignite: Ignite, val cache: IgniteCache<String, T>)

    private val config = CacheConfig.fromJson(JsonObject().put("name", "AUTH_WRITE_BOUNDARY"))
}
