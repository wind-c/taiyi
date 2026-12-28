package com.wind.taiyi.utils

import io.vertx.core.Vertx
import io.vertx.core.Context
import io.vertx.core.Future
import io.vertx.core.VertxOptions
import io.mockk.every
import io.mockk.mockk
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Callable
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class VertxBlockingTest {
    @Test
    fun `submission failures release capacity for both thrown and failed Future rejections`() = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val context = vertx.orCreateContext
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        try {
            for (synchronous in listOf(false, true)) {
                val rejected = mockk<Context>()
                every { rejected.owner() } returns vertx
                every { rejected.executeBlocking(any<Callable<Unit>>(), false) } answers {
                    val failure = RejectedExecutionException("closed worker")
                    if (synchronous) throw failure
                    Future.failedFuture(failure)
                }
                val result = runCatching { rejected.awaitBlockingUnordered {} }
                assertEquals("closed worker", result.exceptionOrNull()?.message)
                assertEquals(26, context.awaitBlockingUnordered { 26 })
            }
        } finally {
            vertx.close().coAwait()
        }
    }

    @Test
    fun `cancelled work already submitted to a busy worker keeps its active slot`() = runBlocking<Unit> {
        val vertx = Vertx.vertx(VertxOptions().setWorkerPoolSize(1))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val context = vertx.orCreateContext
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val cancelledRan = AtomicBoolean(false)
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        val unrelated = context.executeBlocking({
            entered.complete(Unit)
            check(release.await(10, TimeUnit.SECONDS))
        }, false)
        try {
            withTimeout(5_000) { entered.await() }
            val submitted = scope.async(start = CoroutineStart.UNDISPATCHED) {
                context.awaitBlockingUnordered { cancelledRan.set(true) }
            }
            submitted.cancelAndJoin()
            val result = runCatching { context.awaitBlockingUnordered { "must not run" } }
            assertTrue(result.exceptionOrNull() is BlockingTaskRejectedException)
            release.countDown()
            withTimeout(5_000) {
                unrelated.coAwait()
                assertEquals(27, context.awaitBlockingUnordered(waitForCapacity = true) { 27 })
            }
            assertFalse(cancelledRan.get())
        } finally {
            release.countDown()
            scope.cancel()
            vertx.close().coAwait()
        }
    }

    @Test
    fun `cleanup does not retry an error from an admitted physical operation`() = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val attempts = AtomicInteger()
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        try {
            val result = runCatching {
                withTimeout(200) {
                    vertx.orCreateContext.awaitBlockingUnordered(waitForCapacity = true) {
                        attempts.incrementAndGet()
                        throw BlockingTaskRejectedException()
                    }
                }
            }
            assertTrue(result.exceptionOrNull() is BlockingTaskRejectedException,
                "A physical operation failure must propagate instead of retrying the operation")
            assertEquals(1, attempts.get())
        } finally {
            vertx.close().coAwait()
        }
    }

    @Test
    fun `cancelling a running caller does not admit more physical work`() = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val context = vertx.orCreateContext
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val physicalFinished = CompletableDeferred<Unit>()
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        try {
            val running = scope.async(start = CoroutineStart.UNDISPATCHED) {
                context.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                    physicalFinished.complete(Unit)
                }
            }
            withTimeout(5_000) { entered.await() }
            running.cancelAndJoin()
            repeat(20) {
                val result = runCatching { context.awaitBlockingUnordered { "must not run" } }
                assertTrue(result.exceptionOrNull() is BlockingTaskRejectedException)
            }
            release.countDown()
            withTimeout(5_000) { physicalFinished.await(); vertx.drainBlockingTasks() }
        } finally {
            release.countDown()
            scope.cancel()
            vertx.close().coAwait()
        }
    }

    @Test
    fun `cancelling queued work reclaims its queue entry without executing it`() = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val context = vertx.orCreateContext
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val cancelledRan = AtomicBoolean(false)
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 1)
        try {
            val running = scope.async(start = CoroutineStart.UNDISPATCHED) {
                context.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                }
            }
            withTimeout(5_000) { entered.await() }
            val queued = scope.async(start = CoroutineStart.UNDISPATCHED) {
                context.awaitBlockingUnordered { cancelledRan.set(true) }
            }
            queued.cancelAndJoin()
            val replacement = scope.async(start = CoroutineStart.UNDISPATCHED) {
                context.awaitBlockingUnordered { 23 }
            }
            assertFalse(cancelledRan.get())
            release.countDown()
            withTimeout(5_000) {
                running.await()
                assertEquals(23, replacement.await())
            }
            assertFalse(cancelledRan.get())
        } finally {
            release.countDown()
            scope.cancel()
            vertx.close().coAwait()
        }
    }

    @Test
    fun `a failed physical operation releases capacity and keeps its original error`() = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val context = vertx.orCreateContext
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        try {
            val failed = runCatching { context.awaitBlockingUnordered { error("storage failure") } }
            assertEquals("storage failure", failed.exceptionOrNull()?.message)
            assertEquals(24, context.awaitBlockingUnordered { 24 })
        } finally {
            vertx.close().coAwait()
        }
    }

    @Test
    fun `drain is isolated by Vertx owner and seals new submissions`() = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val other = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        other.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        try {
            val running = scope.async(start = CoroutineStart.UNDISPATCHED) {
                vertx.orCreateContext.awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                }
            }
            withTimeout(5_000) { entered.await() }
            withTimeout(1_000) { other.drainBlockingTasks() }
            val closing = scope.async(start = CoroutineStart.UNDISPATCHED) { vertx.drainBlockingTasks() }
            assertFalse(closing.isCompleted, "Drain must wait for physical work")
            val failed = runCatching { vertx.orCreateContext.awaitBlockingUnordered(waitForCapacity = true) { 25 } }
            assertTrue(failed.exceptionOrNull() is IllegalStateException,
                "A sealed executor must fail immediately, including cleanup retries")
            release.countDown()
            withTimeout(5_000) { running.await(); closing.await(); vertx.drainBlockingTasks() }
        } finally {
            release.countDown()
            scope.cancel()
            vertx.close().coAwait()
            other.close().coAwait()
        }
    }

    @Test
    fun `both overloads share a bounded FIFO across contexts`() = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val context = vertx.orCreateContext
        val other = vertx.orCreateContext
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val queuedRan = AtomicBoolean(false)
        val rejectedRan = AtomicBoolean(false)
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 1)
        try {
            val first = scope.async(context.dispatcher()) {
                awaitBlockingUnordered {
                    entered.complete(Unit)
                    check(release.await(10, TimeUnit.SECONDS))
                    11
                }
            }
            withTimeout(5_000) { entered.await() }
            val queued = scope.async(start = CoroutineStart.UNDISPATCHED) {
                other.awaitBlockingUnordered { queuedRan.set(true); 22 }
            }
            val rejected = withTimeout(1_000) {
                runCatching { context.awaitBlockingUnordered { rejectedRan.set(true); 33 } }
            }
            assertTrue(rejected.exceptionOrNull() is BlockingTaskRejectedException,
                "Submissions beyond the shared active and queue limits must be rejected")
            assertFalse(queuedRan.get())
            assertFalse(rejectedRan.get())
            release.countDown()
            withTimeout(5_000) {
                assertEquals(11, first.await())
                assertEquals(22, queued.await())
                assertEquals(44, context.awaitBlockingUnordered { 44 })
            }
        } finally {
            release.countDown()
            scope.cancel()
            vertx.close().coAwait()
        }
    }
}
