package com.wind.taiyi.storage

import com.wind.taiyi.common.TimeConstant.STORAGE_ACCESS_TIMEOUT
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.Context
import io.vertx.core.Vertx
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class AuthDataManagerBoundaryTest {
    @ParameterizedTest
    @ValueSource(strings = ["create", "update", "deactivate", "addPublish", "addSubscribe", "removePublish", "removeSubscribe"])
    fun `user and ACL persistence runs on workers`(operation: String) = withFixture {
        val workerCalls = CopyOnWriteArrayList<Boolean>()
        fun observeWorker() { workerCalls.add(Context.isOnWorkerThread()) }
        every { users.getUser("admin") } answers { observeWorker(); LoginAuthRecord("admin", "old") }
        every { users.saveUser(any()) } answers { observeWorker() }
        every { users.updatePassword(any(), any()) } answers { observeWorker() }
        every { users.deactivateUser(any()) } answers { observeWorker() }
        every { publish.saveAclRule(any()) } answers { observeWorker() }
        every { subscribe.saveAclRule(any()) } answers { observeWorker() }
        every { publish.removeAclRule(any(), any()) } answers { observeWorker(); true }
        every { subscribe.removeAclRule(any(), any()) } answers { observeWorker(); true }

        val success = withContext(context.dispatcher()) { perform(operation) }

        assertTrue(success)
        assertEquals(if (operation == "update" || operation == "deactivate") 2 else 1, workerCalls.size)
        assertTrue(workerCalls.all { it }, "Storage must never execute on the event loop")
    }

    @ParameterizedTest
    @ValueSource(strings = ["create", "update", "deactivate", "addPublish", "addSubscribe", "removePublish", "removeSubscribe"])
    fun `saturation propagates instead of returning a stored business outcome`(operation: String) = withFixture {
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val holding = scope.async {
            context.awaitBlockingUnordered {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
        }
        try {
            withTimeout(5_000) { entered.await() }
            val result = withContext(context.dispatcher()) { runCatching { perform(operation) } }

            assertTrue(result.exceptionOrNull() is BlockingTaskRejectedException)
            verify(exactly = 0) { users.getUser(any()) }
            verify(exactly = 0) { users.saveUser(any()) }
            verify(exactly = 0) { users.updatePassword(any(), any()) }
            verify(exactly = 0) { users.deactivateUser(any()) }
            verify(exactly = 0) { publish.saveAclRule(any()) }
            verify(exactly = 0) { subscribe.saveAclRule(any()) }
            verify(exactly = 0) { publish.removeAclRule(any(), any()) }
            verify(exactly = 0) { subscribe.removeAclRule(any(), any()) }
        } finally {
            release.countDown()
            withTimeout(5_000) { holding.await() }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["update", "deactivate"])
    fun `cancelling a user read waits for physical completion and prevents the next write`(operation: String) = withFixture {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val physicalFinished = AtomicBoolean(false)
        every { users.getUser("admin") } answers {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            physicalFinished.set(true)
            LoginAuthRecord("admin", "old")
        }
        val request = scope.async(context.dispatcher()) { perform(operation) }
        try {
            withTimeout(5_000) { entered.await() }
            request.cancel()
            assertNull(withTimeoutOrNull(100) { request.join(); true })
            assertFalse(physicalFinished.get())
            release.countDown()
            withTimeout(5_000) { request.join() }

            assertTrue(physicalFinished.get())
            verify(exactly = 0) { users.saveUser(any()) }
            verify(exactly = 0) { users.updatePassword(any(), any()) }
            verify(exactly = 0) { users.deactivateUser(any()) }
        } finally {
            release.countDown()
        }
    }

    @Test
    fun `cancellation is propagated rather than converted to false`() = withFixture {
        every { publish.removeAclRule("admin", "sensor/#") } throws CancellationException("request cancelled")

        val result = runCatching { manager.removePublishAclRule("admin", "sensor/#") }

        assertTrue(result.exceptionOrNull() is CancellationException)
    }

    @ParameterizedTest
    @ValueSource(strings = ["rejection", "cancellation"])
    fun `wrapped control flow failures propagate through the data manager`(failureType: String) = withFixture {
        val cause = if (failureType == "rejection") BlockingTaskRejectedException()
        else CancellationException("request cancelled")
        every { publish.removeAclRule("admin", "sensor/#") } throws IllegalStateException("Storage wrapper", cause)

        val result = runCatching { manager.removePublishAclRule("admin", "sensor/#") }

        if (failureType == "rejection") assertTrue(result.exceptionOrNull() is BlockingTaskRejectedException)
        else assertTrue(result.exceptionOrNull() is CancellationException)
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `only the managers own deadline becomes false after the physical read completes`(ownDeadline: Boolean) = withFixture {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val physicalFinished = AtomicBoolean(false)
        every { users.getUser("admin") } answers {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            physicalFinished.set(true)
            LoginAuthRecord("admin", "old")
        }
        val releasing = scope.async {
            entered.await()
            delay(if (ownDeadline) STORAGE_ACCESS_TIMEOUT + 100 else 700)
            release.countDown()
        }
        try {
            val result = runCatching {
                withContext(context.dispatcher()) {
                    if (ownDeadline) manager.updateUserPassword("admin", "password")
                    else withTimeout(500) { manager.updateUserPassword("admin", "password") }
                }
            }

            if (ownDeadline) assertEquals(false, result.getOrThrow())
            else assertTrue(result.exceptionOrNull() is TimeoutCancellationException)
            assertTrue(physicalFinished.get(), "Deadlines cannot abandon physical storage ownership")
            verify(exactly = 0) { users.updatePassword(any(), any()) }
        } finally {
            release.countDown()
            withTimeout(5_000) { releasing.await() }
        }
    }

    @Test
    fun `updating a password persists its hash`() = withFixture {
        every { users.getUser("admin") } returns LoginAuthRecord("admin", "old")

        assertTrue(manager.updateUserPassword("admin", "password"))

        verify(exactly = 1) {
            users.updatePassword("admin", match { it.startsWith("\$argon2id\$v=19\$m=19456,t=2,p=1\$") })
        }
        verify(exactly = 0) { users.updatePassword("admin", "password") }
    }

    @Test
    fun `ordinary storage failure still returns false`() = withFixture {
        every { publish.removeAclRule("admin", "sensor/#") } throws IllegalStateException("storage unavailable")

        assertFalse(manager.removePublishAclRule("admin", "sensor/#"))
    }

    private fun withFixture(test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val fixture = Fixture()
        try {
            withTimeout(15_000) { fixture.test() }
        } finally {
            fixture.scope.cancel()
            fixture.vertx.close().coAwait()
        }
    }

    private class Fixture {
        val vertx = Vertx.vertx()
        val context = vertx.orCreateContext
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val storage = mockk<StorageManager>()
        val users = mockk<LoginAuthStorage>(relaxed = true)
        val publish = mockk<PublishAclStorage>(relaxed = true)
        val subscribe = mockk<SubscribeAclStorage>(relaxed = true)
        val manager = AuthDataManager(storage)

        init {
            every { storage.loginAuthStorage } returns users
            every { storage.publishAclStorage } returns publish
            every { storage.subscribeAclStorage } returns subscribe
        }

        suspend fun perform(operation: String): Boolean = when (operation) {
            "create" -> manager.createUser("admin", "password")
            "update" -> manager.updateUserPassword("admin", "password")
            "deactivate" -> manager.deactivateUser("admin")
            "addPublish" -> manager.addPublishAclRule("admin", "sensor/#", true)
            "addSubscribe" -> manager.addSubscribeAclRule("admin", "sensor/#", true)
            "removePublish" -> manager.removePublishAclRule("admin", "sensor/#")
            "removeSubscribe" -> manager.removeSubscribeAclRule("admin", "sensor/#")
            else -> error("Unknown operation $operation")
        }
    }
}
