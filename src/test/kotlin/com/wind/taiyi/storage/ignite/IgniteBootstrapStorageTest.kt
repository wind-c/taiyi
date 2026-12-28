package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.ExpiryPolicyConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.LoginAuthRecord
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.CachePeekMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.locks.ReentrantLock
import javax.cache.CacheException
import javax.cache.configuration.Factory
import javax.cache.expiry.Duration
import javax.cache.expiry.EternalExpiryPolicy
import javax.cache.expiry.ExpiryPolicy

class IgniteBootstrapStorageTest {
    @ParameterizedTest
    @ValueSource(strings = ["PRIMARY_SYNC", "FULL_ASYNC"])
    fun `configuration rejects declared writes without full backup acknowledgement`(mode: String) {
        val config = safeConfig.copy(writeSynchronizationMode = mode)
        val fixture = cacheFixture { writeSynchronizationMode = CacheWriteSynchronizationMode.FULL_SYNC }

        assertThrows(IllegalArgumentException::class.java) {
            IgniteLoginAuthStorage(fixture.ignite, config)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["CREATED", "ACCESSED", "MODIFIED"])
    fun `configuration rejects declared expiry of user records`(type: String) {
        val config = safeConfig.copy(expiryPolicy = ExpiryPolicyConfig(type, 60_000))
        val fixture = cacheFixture { setExpiryPolicyFactory(EternalExpiryPolicy.factoryOf()) }

        assertThrows(IllegalArgumentException::class.java) {
            IgniteLoginAuthStorage(fixture.ignite, config)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["PRIMARY_SYNC", "FULL_ASYNC"])
    fun `configuration rejects an existing cache without full backup acknowledgement`(mode: String) {
        val fixture = cacheFixture { writeSynchronizationMode = CacheWriteSynchronizationMode.valueOf(mode) }

        assertThrows(IllegalArgumentException::class.java) {
            IgniteLoginAuthStorage(fixture.ignite, safeConfig)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["creation", "update", "access"])
    fun `configuration rejects an existing cache that can expire user records`(stage: String) {
        val finite = Duration(TimeUnit.MINUTES, 1)
        val policy = object : ExpiryPolicy {
            override fun getExpiryForCreation(): Duration = if (stage == "creation") finite else Duration.ETERNAL
            override fun getExpiryForUpdate(): Duration? = if (stage == "update") finite else null
            override fun getExpiryForAccess(): Duration? = if (stage == "access") finite else null
        }
        val fixture = cacheFixture { setExpiryPolicyFactory(Factory { policy }) }

        assertThrows(IllegalArgumentException::class.java) {
            IgniteLoginAuthStorage(fixture.ignite, safeConfig)
        }
    }

    @Test
    fun `lock timeout propagates without a write or releasing an unacquired lock`() {
        val fixture = cacheFixture()
        every { fixture.lock.tryLock(any(), TimeUnit.MILLISECONDS) } returns false
        val storage = IgniteLoginAuthStorage(fixture.ignite, safeConfig)

        assertThrows(TimeoutException::class.java) {
            storage.createBootstrapUserIfEmpty(candidate())
        }

        verify(exactly = 0) { fixture.noRetries.putIfAbsent(any(), any()) }
        verify(exactly = 0) { fixture.lock.unlock() }
    }

    @Test
    fun `failed occupancy lookup propagates its cause and releases the creation lock`() {
        val fixture = cacheFixture()
        val failure = IgniteException("user cache unavailable")
        every { fixture.cache.sizeLong(CachePeekMode.PRIMARY) } throws failure
        val storage = IgniteLoginAuthStorage(fixture.ignite, safeConfig)

        val thrown = assertThrows(IgniteException::class.java) {
            storage.createBootstrapUserIfEmpty(candidate())
        }

        assertSame(failure, thrown)
        verify(exactly = 1) { fixture.lock.unlock() }
        verify(exactly = 0) { fixture.noRetries.putIfAbsent(any(), any()) }
    }

    @Test
    fun `unknown CAS outcome propagates its cause instead of a bootstrap conflict`() {
        val fixture = cacheFixture()
        val failure = CacheException("primary left after accepting the mutation")
        every { fixture.noRetries.putIfAbsent(any(), any()) } throws failure
        val storage = IgniteLoginAuthStorage(fixture.ignite, safeConfig)

        val thrown = assertThrows(CacheException::class.java) {
            storage.createBootstrapUserIfEmpty(candidate())
        }

        assertSame(failure, thrown)
        verify(exactly = 1) { fixture.lock.unlock() }
    }

    @Test
    fun `an existing user record closes bootstrap without another mutation`() {
        val fixture = cacheFixture()
        // Occupancy includes inactive records: authentication queries must not reopen bootstrap.
        every { fixture.cache.sizeLong(CachePeekMode.PRIMARY) } returns 1L
        val storage = IgniteLoginAuthStorage(fixture.ignite, safeConfig)

        assertFalse(storage.createBootstrapUserIfEmpty(candidate()))

        verify(exactly = 0) { fixture.noRetries.putIfAbsent(any(), any()) }
        verify(exactly = 1) { fixture.lock.unlock() }
    }

    @Test
    fun `a confirmed CAS conflict returns false and releases the creation lock`() {
        val fixture = cacheFixture()
        every { fixture.noRetries.putIfAbsent(any(), any()) } returns false
        val storage = IgniteLoginAuthStorage(fixture.ignite, safeConfig)

        assertFalse(storage.createBootstrapUserIfEmpty(candidate()))

        verify(exactly = 1) { fixture.lock.unlock() }
    }

    @ParameterizedTest
    @ValueSource(strings = ["ATOMIC", "TRANSACTIONAL"])
    fun `successful bootstrap stores the real user at one stable key without automatic retries`(mode: String) {
        val fixture = cacheFixture()
        val committed = mutableMapOf<String, LoginAuthRecord>()
        every { fixture.noRetries.putIfAbsent(any(), any()) } answers {
            committed.putIfAbsent(firstArg(), secondArg()) == null
        }
        val storage = IgniteLoginAuthStorage(fixture.ignite, safeConfig.copy(atomicityMode = mode))
        val user = candidate()

        assertTrue(storage.createBootstrapUserIfEmpty(user))

        assertEquals(mapOf("taiyi-bootstrap-admin" to user.copy(id = "taiyi-bootstrap-admin")), committed)
        verify(exactly = 1) { fixture.lock.unlock() }
        // close() would remove the named cluster lock needed by later ordinary saves.
        verify(exactly = 0) { fixture.lock.close() }
    }

    @Test
    fun `ordinary save waits for bootstrap across storage instances using the same creation lock`() {
        val fixture = cacheFixture()
        val creationGate = ReentrantLock()
        val bootstrapEntered = CountDownLatch(1)
        val releaseBootstrap = CountDownLatch(1)
        val ordinaryLockAttempted = CountDownLatch(1)
        val committed = ConcurrentHashMap<String, LoginAuthRecord>()
        every { fixture.ignite.reentrantLock(any(), any(), any(), any()) } answers {
            assertEquals("${safeConfig.name}:user-creation", firstArg<String>())
            fixture.lock
        }
        every { fixture.lock.tryLock(any(), TimeUnit.MILLISECONDS) } answers {
            if (creationGate.isLocked) ordinaryLockAttempted.countDown()
            creationGate.tryLock(firstArg<Long>(), secondArg<TimeUnit>())
        }
        every { fixture.lock.unlock() } answers { creationGate.unlock() }
        every { fixture.cache.sizeLong(CachePeekMode.PRIMARY) } answers {
            bootstrapEntered.countDown()
            check(releaseBootstrap.await(5, TimeUnit.SECONDS)) { "Bootstrap was not released" }
            committed.size.toLong()
        }
        every { fixture.noRetries.putIfAbsent(any(), any()) } answers {
            committed.putIfAbsent(firstArg(), secondArg()) == null
        }
        every { fixture.cache.get(any()) } answers { committed[firstArg<String>()] }
        every { fixture.cache.put(any(), any()) } answers { committed[firstArg<String>()] = secondArg() }
        val bootstrapStorage = IgniteLoginAuthStorage(fixture.ignite, safeConfig)
        val ordinaryStorage = IgniteLoginAuthStorage(fixture.ignite, safeConfig)
        val bootstrapUser = candidate()
        val ordinaryUser = LoginAuthRecord("seed-admin", "seed-hash", createdAt = 456, id = "seed-user-id")
        val executor = Executors.newFixedThreadPool(2)
        try {
            val bootstrap = executor.submit(Callable { bootstrapStorage.createBootstrapUserIfEmpty(bootstrapUser) })
            assertTrue(bootstrapEntered.await(5, TimeUnit.SECONDS))
            val saving = executor.submit(Callable { ordinaryStorage.saveUser(ordinaryUser) })
            assertTrue(ordinaryLockAttempted.await(5, TimeUnit.SECONDS))

            assertThrows(TimeoutException::class.java) { saving.get(100, TimeUnit.MILLISECONDS) }
            verify(exactly = 0) { fixture.cache.put(any(), any()) }

            releaseBootstrap.countDown()
            assertTrue(bootstrap.get(5, TimeUnit.SECONDS))
            saving.get(5, TimeUnit.SECONDS)
            assertEquals(mapOf(
                "taiyi-bootstrap-admin" to bootstrapUser.copy(id = "taiyi-bootstrap-admin"),
                "seed-user-id" to ordinaryUser
            ), committed)
            verify(exactly = 2) { fixture.lock.unlock() }
        } finally {
            releaseBootstrap.countDown()
            executor.shutdownNow()
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS))
        }
    }

    @Test
    fun `configuration accepts explicit eternal update and access policies`() {
        val policy = object : ExpiryPolicy {
            override fun getExpiryForCreation(): Duration = Duration.ETERNAL
            override fun getExpiryForUpdate(): Duration = Duration.ETERNAL
            override fun getExpiryForAccess(): Duration = Duration.ETERNAL
        }
        val fixture = cacheFixture { setExpiryPolicyFactory(Factory { policy }) }
        val storage = IgniteLoginAuthStorage(fixture.ignite, safeConfig)

        assertTrue(storage.createBootstrapUserIfEmpty(candidate()))
    }

    private fun candidate() = LoginAuthRecord("admin", "hashed-password", createdAt = 123, id = "caller-generated-id")

    private fun cacheFixture(
        configureActual: CacheConfiguration<String, LoginAuthRecord>.() -> Unit = {}
    ): CacheFixture {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, LoginAuthRecord>>()
        val noRetries = mockk<IgniteCache<String, LoginAuthRecord>>()
        val lock = mockk<IgniteLock>()
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, LoginAuthRecord>>()) } answers {
            val actual = CacheConfiguration(firstArg<CacheConfiguration<String, LoginAuthRecord>>()).apply(configureActual)
            every { cache.getConfiguration(any<Class<CacheConfiguration<String, LoginAuthRecord>>>()) } returns actual
            cache
        }
        every { ignite.reentrantLock(any(), any(), any(), any()) } returns lock
        every { lock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
        every { lock.unlock() } returns Unit
        every { cache.sizeLong(CachePeekMode.PRIMARY) } returns 0L
        every { cache.withNoRetries() } returns noRetries
        every { noRetries.putIfAbsent(any(), any()) } returns true
        return CacheFixture(ignite, cache, noRetries, lock)
    }

    private data class CacheFixture(
        val ignite: Ignite,
        val cache: IgniteCache<String, LoginAuthRecord>,
        val noRetries: IgniteCache<String, LoginAuthRecord>,
        val lock: IgniteLock
    )

    private val safeConfig = CacheConfig.fromJson(JsonObject().put("name", CacheName.LOGIN_AUTH))
}
