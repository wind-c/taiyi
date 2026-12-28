package com.wind.taiyi.utils

import com.wind.taiyi.config.BlockingTasksConfig
import io.vertx.core.Context
import io.vertx.core.Vertx
import io.vertx.core.shareddata.Shareable
import kotlinx.coroutines.CancellableContinuation
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.atomic.AtomicBoolean

open class BlockingTaskRejectedException : RejectedExecutionException("Blocking task capacity exhausted")

private class BlockingQueueFullException : BlockingTaskRejectedException()

private const val BLOCKING_TASKS_MAP = "taiyi.blocking.tasks"
private const val EXECUTOR_KEY = "executor"
private const val CAPACITY_RETRY_DELAY_MS = 10L

/** Configure once, before deploying any blocking-task producers. */
fun Vertx.configureBlockingTasks(maxConcurrent: Int, maxQueued: Int) {
    require(maxConcurrent > 0) { "maxConcurrent must be positive" }
    require(maxQueued >= 0) { "maxQueued must not be negative" }
    val limits = BlockingTasksConfig(maxConcurrent, maxQueued)
    val previous = sharedData().getLocalMap<String, BlockingTasks>(BLOCKING_TASKS_MAP)
        .putIfAbsent(EXECUTOR_KEY, BlockingTasks(limits))
    check(previous == null || previous.limits == limits) { "Blocking task limits are already configured" }
}

data class BlockingTasksSnapshot(
    val active: Int,
    val queued: Int,
    val maxConcurrent: Int,
    val maxQueued: Int,
    val rejectedTotal: Long
)

/** Read-only operational snapshot of the bounded blocking-task worker boundary. */
fun Vertx.blockingTasksSnapshot(): BlockingTasksSnapshot {
    val map = sharedData().getLocalMap<String, BlockingTasks>(BLOCKING_TASKS_MAP)
    return map[EXECUTOR_KEY]?.snapshot() ?: BlockingTasksSnapshot(
        active = 0,
        queued = 0,
        maxConcurrent = BlockingTasksConfig().maxConcurrent,
        maxQueued = BlockingTasksConfig().maxQueued,
        rejectedTotal = 0L
    )
}

/** Stop producers and undeploy their owners before sealing and draining the worker boundary. */
suspend fun Vertx.drainBlockingTasks() {
    blockingTasks().drain()
}

private fun Vertx.blockingTasks(): BlockingTasks {
    val map = sharedData().getLocalMap<String, BlockingTasks>(BLOCKING_TASKS_MAP)
    return map[EXECUTOR_KEY] ?: BlockingTasks(BlockingTasksConfig()).let { candidate ->
        map.putIfAbsent(EXECUTOR_KEY, candidate) ?: candidate
    }
}

/** Keep the caller responsible for a physical storage operation, including during shutdown. */
suspend fun <T> awaitStorageOperation(block: () -> T): T {
    return awaitStorageOperation(waitForCapacity = false, block = block)
}

/** Already accepted work can wait for a slot while remaining cancellable until admission. */
internal suspend fun <T> awaitStorageOperation(waitForCapacity: Boolean, block: () -> T): T {
    while (true) {
        currentCoroutineContext().ensureActive()
        val result = withContext(NonCancellable) { runCatching { awaitBlockingUnordered(block = block) } }
        currentCoroutineContext().ensureActive()
        if (!waitForCapacity || result.exceptionOrNull() !is BlockingQueueFullException) return result.getOrThrow()
        delay(CAPACITY_RETRY_DELAY_MS)
    }
}

/**
 * Offload blocking I/O without the per-context ordered executeBlocking queue.
 * Both overloads use one finite admission queue per Vert.x owner. Cancelling a
 * submitted caller does not release its slot until its physical work finishes.
 * Without a Vert.x context the block still runs synchronously (for storage unit tests).
 *
 * Only required teardown operations should wait for capacity. They retry admission
 * without occupying a worker or extending the executor's queue; their lifecycle
 * owner must bound the number of concurrent callers and await their completion.
 */
suspend fun <T> awaitBlockingUnordered(waitForCapacity: Boolean = false, block: () -> T): T {
    currentCoroutineContext().ensureActive()
    val context = Vertx.currentContext() ?: return block()
    return context.awaitBlockingUnordered(waitForCapacity, block)
}

suspend fun <T> Context.awaitBlockingUnordered(waitForCapacity: Boolean = false, block: () -> T): T {
    val tasks = owner().blockingTasks()
    while (true) {
        currentCoroutineContext().ensureActive()
        try {
            return tasks.await(this, block)
        } catch (rejected: BlockingQueueFullException) {
            if (!waitForCapacity) throw rejected
            delay(CAPACITY_RETRY_DELAY_MS)
        }
    }
}

/** Vert.x owns this Shareable; no static registry retains stopped instances or contexts. */
private class BlockingTasks(val limits: BlockingTasksConfig) : Shareable {
    private val lock = Any()
    private val queued = ArrayDeque<BlockingTask<*>>()
    private var active = 0
    private var rejectedTotal = 0L
    private var sealed = false
    private val drained = CompletableDeferred<Unit>()

    fun snapshot(): BlockingTasksSnapshot = synchronized(lock) {
        BlockingTasksSnapshot(
            active = active,
            queued = queued.size,
            maxConcurrent = limits.maxConcurrent,
            maxQueued = limits.maxQueued,
            rejectedTotal = rejectedTotal
        )
    }

    suspend fun <T> await(context: Context, block: () -> T): T = suspendCancellableCoroutine { continuation ->
        val task = BlockingTask(context, block, continuation, this)
        val submit = synchronized(lock) {
            check(!sealed) { "Blocking task executor is draining" }
            if (!continuation.isActive) return@suspendCancellableCoroutine
            if (active < limits.maxConcurrent) {
                active++
                true
            } else {
                if (queued.size >= limits.maxQueued) {
                    rejectedTotal++
                    throw BlockingQueueFullException()
                }
                queued.addLast(task)
                false
            }
        }
        continuation.invokeOnCancellation {
            // Only work still in our queue can relinquish capacity on cancellation.
            synchronized(lock) { queued.remove(task) }
        }
        if (submit) dispatch(task)
    }

    suspend fun drain() {
        synchronized(lock) {
            sealed = true
            if (active == 0) drained.complete(Unit)
        }
        drained.await()
    }

    fun completed() {
        val next = synchronized(lock) {
            active--
            val next = queued.removeFirstOrNull()
            if (next != null) active++
            if (sealed && active == 0) drained.complete(Unit)
            next
        }
        next?.let { dispatch(it) }
    }

    private fun dispatch(task: BlockingTask<*>) {
        try {
            task.context.executeBlocking({ task.run() }, false).onFailure { task.fail(it) }
        } catch (failure: Exception) {
            // Vert.x may both fail its Future and throw on rejected submission.
            task.fail(failure)
        }
    }
}

private class BlockingTask<T>(
    val context: Context,
    private val block: () -> T,
    private val continuation: CancellableContinuation<T>,
    private val owner: BlockingTasks
) {
    private val finished = AtomicBoolean(false)

    fun run() {
        val result = runCatching {
            continuation.context.ensureActive()
            block()
        }
        complete(result)
    }

    fun fail(failure: Throwable) = complete(Result.failure(failure))

    private fun complete(result: Result<T>) {
        if (finished.compareAndSet(false, true)) {
            // Release on the physical worker, independently of event-loop callbacks
            // and of the suspending caller's cancellation or timeout.
            owner.completed()
            continuation.resumeWith(result)
        }
    }
}
