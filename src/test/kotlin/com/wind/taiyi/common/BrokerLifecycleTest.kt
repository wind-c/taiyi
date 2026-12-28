package com.wind.taiyi.common

import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.Vertx
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.json.JsonObject
import com.wind.taiyi.verticles.MainVerticle
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class BrokerLifecycleTest {
    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `shutdown drains a physically running task after its waiter is cancelled`(explicitContext: Boolean) = runBlocking {
        val vertx = Vertx.vertx()
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        val context = vertx.orCreateContext
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val entered = CompletableDeferred<Unit>()
        val listenersStopped = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val physicalFinished = AtomicBoolean(false)
        val storageClosed = AtomicBoolean(false)
        val storage = mockk<StorageManager>(relaxed = true)
        every { storage.stopAsyncListeners() } answers { listenersStopped.complete(Unit); Unit }
        every { storage.shutdown() } answers {
            assertTrue(physicalFinished.get(), "Storage must outlive a worker whose waiter was cancelled")
            storageClosed.set(true)
        }
        try {
            val task = scope.async(context.dispatcher()) {
                val blocking = {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                    physicalFinished.set(true)
                }
                if (explicitContext) context.awaitBlockingUnordered(block = blocking)
                else awaitBlockingUnordered(block = blocking)
            }
            withTimeout(5_000) { entered.await() }
            task.cancelAndJoin()
            assertFalse(physicalFinished.get(), "Cancelling the waiter must leave the physical task running")

            val closing = scope.async { BrokerLifecycle(vertx, storage).shutdown() }
            withTimeout(5_000) { listenersStopped.await() }
            assertNull(withTimeoutOrNull(150) { closing.await(); true },
                "The broker must await physical tasks even after their coroutine waiter has stopped")
            assertFalse(closing.isCompleted)
            assertFalse(storageClosed.get())

            release.countDown()
            withTimeout(5_000) { closing.await() }
            assertTrue(physicalFinished.get())
            assertTrue(storageClosed.get())
            verify(exactly = 1) { storage.stopAsyncListeners() }
            verify(exactly = 1) { storage.shutdown() }
        } finally {
            release.countDown()
            scope.cancel()
            vertx.close().coAwait()
        }
    }

    @Test
    fun `shutdown waits for an in progress deployment before sealing storage listeners`() = runBlocking {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val initialized = AtomicBoolean(false)
        val listenersStopped = AtomicBoolean(false)
        val storage = mockk<StorageManager>(relaxed = true)
        every { storage.stopAsyncListeners() } answers {
            assertTrue(initialized.get())
            listenersStopped.set(true)
        }
        val deployment = vertx.deployVerticle(object : CoroutineVerticle() {
            private var consumer: MessageConsumer<JsonObject>? = null
            override suspend fun start() {
                entered.complete(Unit)
                release.await()
                consumer = vertx.eventBus().localConsumer<JsonObject>(MainVerticle.SHUTDOWN_ADDRESS)
                    .handler { it.reply(null) }
                consumer?.completion()?.coAwait()
                initialized.set(true)
            }
        })
        try {
            withTimeout(5_000) { entered.await() }
            val closing = scope.async { BrokerLifecycle(vertx, storage, deployment).shutdown() }
            assertNull(withTimeoutOrNull(100) { closing.await(); true })
            assertFalse(listenersStopped.get())
            release.complete(Unit)
            withTimeout(5_000) { closing.await() }
            assertTrue(listenersStopped.get())
            verify(exactly = 1) { storage.shutdown() }
        } finally {
            release.complete(Unit)
            scope.cancel()
            vertx.close().coAwait()
        }
    }

    @Test
    fun `shutdown attempts remaining stages and shares the original aggregate failure`() = runBlocking {
        val vertx = Vertx.vertx()
        val storage = mockk<StorageManager>(relaxed = true)
        val listenerFailure = IllegalStateException("listener failure")
        val storageFailure = IllegalStateException("storage failure")
        every { storage.stopAsyncListeners() } throws listenerFailure
        every { storage.shutdown() } throws storageFailure
        vertx.deployVerticle(object : CoroutineVerticle() {
            override suspend fun stop() { error("deployment stop failure") }
        }).coAwait()
        val lifecycle = BrokerLifecycle(vertx, storage)
        try {
            val failure = runCatching { lifecycle.shutdown() }.exceptionOrNull()
            requireNotNull(failure)
            // Coroutine stack recovery may copy exceptions with the original as their cause.
            fun aggregate(error: Throwable): Throwable = generateSequence(error) { it.cause }
                .last { it.message == "Broker shutdown failed" }
            val original = aggregate(failure)
            val failures = listOfNotNull(original.cause) + original.suppressed
            assertTrue(failures.any { error ->
                generateSequence(error) { it.cause }.any { it === listenerFailure }
            })
            assertTrue(failures.any { error ->
                generateSequence(error) { it.cause }.any { it === storageFailure }
            })
            assertTrue(failures.any { error ->
                generateSequence(error) { it.cause }.any { it.message == "deployment stop failure" }
            })
            assertTrue(vertx.deploymentIDs().isEmpty())
            assertSame(original, aggregate(requireNotNull(runCatching { lifecycle.shutdown() }.exceptionOrNull())))
            verify(exactly = 1) { storage.stopAsyncListeners() }
            verify(exactly = 1) { storage.shutdown() }
        } finally {
            vertx.close().coAwait()
        }
    }

    @Test
    fun `cancelled and repeated callers share shutdown until Vertx has drained before storage closes`() = runBlocking {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val stopping = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val stopped = AtomicBoolean(false)
        val storageClosed = AtomicBoolean(false)
        val storage = mockk<StorageManager>(relaxed = true)
        every { storage.shutdown() } answers {
            assertTrue(stopped.get(), "Ignite must stay alive until Vert.x and cluster leave have finished")
            storageClosed.set(true)
        }
        vertx.deployVerticle(object : CoroutineVerticle() {
            override suspend fun stop() = withContext(NonCancellable) {
                stopping.complete(Unit)
                release.await()
                stopped.set(true)
            }
        }).coAwait()
        val lifecycle = BrokerLifecycle(vertx, storage)
        try {
            val first = scope.async { lifecycle.shutdown() }
            withTimeout(5_000) { stopping.await() }
            assertFalse(storageClosed.get())
            first.cancel()
            val second = scope.async { lifecycle.shutdown() }
            assertNull(withTimeoutOrNull(100) { second.await(); true },
                "Repeated shutdown must await the original close, even after its caller is cancelled")
            assertFalse(storageClosed.get())
            release.complete(Unit)
            withTimeout(5_000) { second.await(); first.join() }
            lifecycle.shutdown()
            assertTrue(storageClosed.get())
            verify(exactly = 1) { storage.stopAsyncListeners() }
            verify(exactly = 1) { storage.shutdown() }
        } finally {
            release.complete(Unit)
            scope.cancel()
            vertx.close().coAwait()
        }
    }
}
