package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.LoginAuthRecord
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.TimeUnit
import javax.cache.CacheException
import javax.cache.processor.EntryProcessor

class IgniteRoleStorageBoundaryTest {
    @Test
    fun `identity lookup propagates a native failure rather than treating the account as missing`() {
        val fixture = fixture()
        val failure = CacheException("login identity unavailable")
        every { fixture.cache.get("user-id") } throws failure

        val thrown = assertThrows(CacheException::class.java) { fixture.storage.getUserById("user-id") }

        assertSame(failure, thrown)
    }

    @Test
    fun `role update propagates an unknown native commit outcome without retrying`() {
        val fixture = fixture()
        val noRetries = mockk<IgniteCache<String, LoginAuthRecord>>()
        val failure = CacheException("role update commit outcome unknown")
        every { fixture.cache.withNoRetries() } returns noRetries
        every {
            noRetries.invoke(any<String>(), any<EntryProcessor<String, LoginAuthRecord, Boolean>>(), *anyVararg())
        } throws failure

        val thrown = assertThrows(CacheException::class.java) {
            fixture.storage.updateRoles(LoginAuthRecord("operator", "hash", id = "user-id"), setOf("admin"))
        }

        assertSame(failure, thrown)
        verify(exactly = 1) {
            noRetries.invoke("user-id", any<EntryProcessor<String, LoginAuthRecord, Boolean>>(), *anyVararg())
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["query", "materialize", "close"])
    fun `configured seed lookup failures propagate without treating storage as empty`(stage: String) {
        val fixture = fixture()
        val cursor = mockk<FieldsQueryCursor<List<*>>>()
        val failure = CacheException("configured seed lookup $stage failed")
        every { fixture.cache.query(any<SqlFieldsQuery>()) } returns cursor
        every { cursor.all } returns emptyList()
        every { cursor.close() } returns Unit
        when (stage) {
            "query" -> every { fixture.cache.query(any<SqlFieldsQuery>()) } throws failure
            "materialize" -> every { cursor.all } throws failure
            "close" -> every { cursor.close() } throws failure
        }

        val thrown = assertThrows(CacheException::class.java) {
            fixture.storage.createConfiguredUserIfAbsent(LoginAuthRecord("operator", "hash", roles = setOf("admin")))
        }

        assertSame(failure, thrown)
        verify(exactly = 0) { fixture.cache.withNoRetries() }
        verify(exactly = 1) { fixture.lock.unlock() }
        verify(exactly = if (stage == "query") 0 else 1) { cursor.close() }
    }

    @Test
    fun `configured seed propagates an unknown commit and reuses one stable key on a later attempt`() {
        val fixture = fixture()
        val cursor = mockk<FieldsQueryCursor<List<*>>>()
        val noRetries = mockk<IgniteCache<String, LoginAuthRecord>>()
        val failure = CacheException("configured seed commit outcome unknown")
        val committed = mutableMapOf<String, LoginAuthRecord>()
        every { fixture.cache.query(any<SqlFieldsQuery>()) } returns cursor
        // Even a subsequent presence read missing the first commit must not create another key.
        every { cursor.all } returns emptyList()
        every { cursor.close() } returns Unit
        every { fixture.cache.withNoRetries() } returns noRetries
        every { noRetries.putIfAbsent(any(), any()) } answers {
            val key = firstArg<String>()
            val record = secondArg<LoginAuthRecord>()
            if (committed.putIfAbsent(key, record) == null) throw failure
            false
        }
        val original = LoginAuthRecord("operator", "first-hash", id = "ignored-input-id", roles = setOf("admin"))
        val stableId = "taiyi-configured-user:operator"

        val thrown = assertThrows(CacheException::class.java) {
            fixture.storage.createConfiguredUserIfAbsent(original)
        }

        assertSame(failure, thrown)
        verify(exactly = 1) { noRetries.putIfAbsent(any(), any()) }
        assertEquals(mapOf(stableId to original.copy(id = stableId)), committed)

        val retry = original.copy(password = "second-hash", id = "different-input-id", roles = setOf("client"))
        assertFalse(fixture.storage.createConfiguredUserIfAbsent(retry))
        assertEquals(mapOf(stableId to original.copy(id = stableId)), committed)
        verify(exactly = 1) { noRetries.putIfAbsent(stableId, original.copy(id = stableId)) }
        verify(exactly = 1) { noRetries.putIfAbsent(stableId, retry.copy(id = stableId)) }
        verify(exactly = 2) { fixture.lock.unlock() }
        verify(exactly = 2) { cursor.close() }
    }

    private fun fixture(): Fixture {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, LoginAuthRecord>>()
        val lock = mockk<IgniteLock>()
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, LoginAuthRecord>>()) } answers {
            val configuration = firstArg<CacheConfiguration<String, LoginAuthRecord>>()
            every { cache.getConfiguration(any<Class<CacheConfiguration<String, LoginAuthRecord>>>()) } returns configuration
            cache
        }
        every { lock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
        every { lock.unlock() } returns Unit
        every { ignite.reentrantLock(any(), any(), any(), any()) } returns lock
        val storage = IgniteLoginAuthStorage(ignite, CacheConfig.fromJson(JsonObject().put("name", CacheName.LOGIN_AUTH)))
        return Fixture(cache, lock, storage)
    }

    private data class Fixture(
        val cache: IgniteCache<String, LoginAuthRecord>,
        val lock: IgniteLock,
        val storage: IgniteLoginAuthStorage
    )
}
