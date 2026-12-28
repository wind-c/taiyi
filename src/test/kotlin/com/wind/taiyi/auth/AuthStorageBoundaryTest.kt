package com.wind.taiyi.auth

import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.TimeConstant
import com.wind.taiyi.storage.AuthDataManager
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.LoginAuthStorage
import com.wind.taiyi.storage.PublishAclStorage
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscribeAclStorage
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
import io.vertx.mqtt.MqttAuth
import io.vertx.mqtt.MqttEndpoint
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class AuthStorageBoundaryTest {
    @ParameterizedTest
    @ValueSource(strings = ["authenticate", "publish", "subscribe"])
    fun `parent timeout is not converted to an authentication or ACL decision`(operation: String) = withFixture {
        val parentJob = CompletableDeferred<Job>()
        val continued = AtomicBoolean(false)
        storageReads {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
        }
        val request = scope.async(context.dispatcher()) {
            runCatching {
                withTimeout(150) {
                    parentJob.complete(currentCoroutineContext().job)
                    managed(operation)
                    continued.set(true)
                }
            }
        }
        withTimeout(5_000) {
            entered.await()
            val timedParent = parentJob.await()
            while (timedParent.isActive) delay(1)
        }
        release.countDown()
        val result = withTimeout(5_000) { request.await() }

        assertTrue(result.exceptionOrNull() is TimeoutCancellationException)
        assertFalse(continued.get(), "A parent deadline must abort subsequent caller work")
        assertEquals(0, manager.getStatistics()["publishAclCacheSize"])
    }

    @Test
    fun `an owned storage timeout denies without cancelling the active caller or caching the timeout`() = withFixture {
        storageReads {
            vertx.setTimer(TimeConstant.STORAGE_ACCESS_TIMEOUT + 100) { release.countDown() }
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
        }
        val request = scope.async(context.dispatcher()) { manager.checkPublishPermission("client", "sensor/value") }
        withTimeout(5_000) { entered.await() }

        assertFalse(withTimeout(TimeConstant.STORAGE_ACCESS_TIMEOUT + 2_000) { request.await() })
        assertFalse(request.isCancelled, "An owned timeout retains the original fail-closed return contract")
        assertEquals(0, manager.getStatistics()["publishAclCacheSize"])

        storageReads {}
        assertTrue(scope.async(context.dispatcher()) { manager.checkPublishPermission("client", "sensor/value") }.await())
        verify(exactly = 2) { publish.getSimpleAclRulesByClient("client") }
    }

    @ParameterizedTest
    @ValueSource(strings = ["authenticate", "publish", "subscribe"])
    fun `local authentication storage does not block the event loop`(operation: String) = withFixture {
        val onEventLoop = AtomicBoolean(false)
        storageReads {
            onEventLoop.set(Context.isOnEventLoopThread())
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
        }
        val request = scope.async(context.dispatcher()) { local(operation) }
        withTimeout(5_000) { entered.await() }
        val heartbeat = CompletableDeferred<Unit>()
        context.runOnContext { heartbeat.complete(Unit) }
        val responsive = withTimeoutOrNull(200) { heartbeat.await(); true }
        release.countDown()
        withTimeout(5_000) { request.await() }

        assertEquals(true, responsive, "A slow auth/ACL read must leave its event loop responsive")
        assertFalse(onEventLoop.get(), "Blocking storage must run on a worker")
    }

    @ParameterizedTest
    @ValueSource(strings = ["authenticate", "publish", "subscribe"])
    fun `auth manager propagates shared overload and recovers without caching rejection`(operation: String) = withFixture {
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        storageReads {}
        val holding = scope.async {
            context.awaitBlockingUnordered {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
        }
        withTimeout(5_000) { entered.await() }
        val rejected = withTimeout(1_000) {
            scope.async(context.dispatcher()) { runCatching { managed(operation) } }.await()
        }
        assertTrue(rejected.exceptionOrNull() is BlockingTaskRejectedException,
            "Infrastructure overload must propagate instead of becoming an authentication or ACL decision")
        verify(exactly = 0) { users.getUser(any()) }
        verify(exactly = 0) { publish.getSimpleAclRulesByClient(any()) }
        verify(exactly = 0) { subscribe.getSimpleAclRulesByClient(any()) }
        assertEquals(0, manager.getStatistics()["publishAclCacheSize"])

        release.countDown()
        withTimeout(5_000) {
            holding.await()
            assertTrue(scope.async(context.dispatcher()) { managed(operation) }.await())
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["authenticate", "publish", "subscribe"])
    fun `auth manager does not swallow parent cancellation after physical storage completes`(operation: String) = withFixture {
        val continued = AtomicBoolean(false)
        storageReads {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
        }
        val request = scope.launch(context.dispatcher()) {
            managed(operation)
            continued.set(true)
        }
        withTimeout(5_000) { entered.await() }
        request.cancel()
        release.countDown()
        withTimeout(5_000) { request.join() }

        assertFalse(continued.get(), "Cancellation must abort the caller before a subsequent operation can run")
        assertEquals(0, manager.getStatistics()["publishAclCacheSize"])
    }

    @ParameterizedTest
    @CsvSource("authenticate,rejection", "authenticate,cancellation", "publish,rejection", "publish,cancellation",
        "subscribe,rejection", "subscribe,cancellation")
    fun `wrapped storage control flow failures propagate without caching a decision`(operation: String, failureType: String) = withFixture {
        val cause = if (failureType == "rejection") BlockingTaskRejectedException()
            else CancellationException("provider request cancelled")
        storageReads { throw IllegalStateException("Storage provider wrapper", cause) }

        val result = withTimeout(5_000) {
            scope.async(context.dispatcher()) { runCatching { managed(operation) } }.await()
        }

        if (failureType == "rejection") assertTrue(result.exceptionOrNull() is BlockingTaskRejectedException)
        else assertTrue(result.exceptionOrNull() is CancellationException)
        assertEquals(cause.message, result.exceptionOrNull()?.message)
        assertEquals(0, manager.getStatistics()["publishAclCacheSize"])

        storageReads {}
        assertTrue(scope.async(context.dispatcher()) { managed(operation) }.await())
    }

    @Test
    fun `cached permission hits respect caller cancellation`() = withFixture {
        storageReads {}
        assertTrue(manager.checkPublishPermission("client", "sensor/value"))
        val continued = AtomicBoolean(false)

        val request = scope.launch {
            cancel()
            manager.checkPublishPermission("client", "sensor/value")
            continued.set(true)
        }
        withTimeout(5_000) { request.join() }

        assertFalse(continued.get(), "A cached allow must not bypass cancellation")
        verify(exactly = 1) { publish.getSimpleAclRulesByClient("client") }
    }

    @ParameterizedTest
    @ValueSource(strings = ["authenticate", "publish", "subscribe"])
    fun `parent cancellation wins when physical storage fails`(operation: String) = withFixture {
        val continued = AtomicBoolean(false)
        storageReads {
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
            throw IllegalStateException("storage failed after cancellation")
        }
        val request = scope.launch(context.dispatcher()) {
            managed(operation)
            continued.set(true)
        }
        withTimeout(5_000) { entered.await() }
        request.cancel()
        release.countDown()
        withTimeout(5_000) { request.join() }

        assertFalse(continued.get(), "A physical failure must not convert cancellation into a denied decision")
        assertEquals(0, manager.getStatistics()["publishAclCacheSize"])
    }

    @Test
    fun `real denied ACL decisions remain cacheable`() = withFixture {
        every { publish.getSimpleAclRulesByClient("client") } returns emptyList()

        assertFalse(manager.checkPublishPermission("client", "sensor/value"))
        assertFalse(manager.checkPublishPermission("client", "sensor/value"))

        verify(exactly = 1) { publish.getSimpleAclRulesByClient("client") }
        assertEquals(1, manager.getStatistics()["publishAclCacheSize"])
    }

    private fun withFixture(test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val fixture = Fixture()
        try {
            withTimeout(15_000) { fixture.test() }
        } finally {
            fixture.release.countDown()
            fixture.scope.cancel()
            fixture.vertx.close().coAwait()
        }
    }

    private class Fixture {
        val vertx = Vertx.vertx()
        val context = vertx.orCreateContext
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val storage = mockk<StorageManager>()
        val users = mockk<LoginAuthStorage>()
        val publish = mockk<PublishAclStorage>()
        val subscribe = mockk<SubscribeAclStorage>()
        val manager: AuthManager
        private val local: LocalStorageAuth
        private val endpoint = mockk<MqttEndpoint>()

        init {
            every { storage.loginAuthStorage } returns users
            every { storage.publishAclStorage } returns publish
            every { storage.subscribeAclStorage } returns subscribe
            every { endpoint.auth() } returns MqttAuth("user", "password")
            every { endpoint.clientIdentifier() } returns "client"
            every { endpoint.protocolVersion() } returns 5
            manager = AuthManager(storage)
            local = LocalStorageAuth(storage)
        }

        fun storageReads(beforeRead: () -> Unit) {
            val user = LoginAuthRecord("user", AuthDataManager.hashPassword("password"))
            every { users.getUser("user") } answers { beforeRead(); user }
            every { publish.getSimpleAclRulesByClient("client") } answers {
                beforeRead()
                listOf("sensor/#" to true)
            }
            every { subscribe.getSimpleAclRulesByClient("client") } answers {
                beforeRead()
                listOf("sensor/#" to true)
            }
        }

        suspend fun local(operation: String): Any = when (operation) {
            "authenticate" -> local.authenticate("user", "password")
            "publish" -> local.checkPublishPermission("client", "sensor/value")
            "subscribe" -> local.checkSubscribePermission("client", "sensor/value")
            else -> error("Unknown operation: $operation")
        }

        suspend fun managed(operation: String): Boolean = when (operation) {
            "authenticate" -> manager.authenticateUser(endpoint).first
            "publish" -> manager.checkPublishPermission("client", "sensor/value")
            "subscribe" -> manager.checkSubscribePermission("client", "sensor/value")
            else -> error("Unknown operation: $operation")
        }
    }
}
