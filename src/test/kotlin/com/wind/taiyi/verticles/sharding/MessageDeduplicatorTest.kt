package com.wind.taiyi.verticles.sharding

import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class MessageDeduplicatorTest {

    @Test
    fun `should skip duplicate delivery of same message to same subscriber`() {
        val dedup = MessageDeduplicator()

        assertFalse(dedup.shouldSkip("msg-1", "client-a"), "首次投递应放行")
        assertTrue(dedup.shouldSkip("msg-1", "client-a"), "同一消息对同一订阅者的重复投递应跳过")
    }

    @Test
    fun `should allow different subscribers of same message`() {
        val dedup = MessageDeduplicator()

        assertFalse(dedup.shouldSkip("msg-1", "client-a"))
        assertFalse(dedup.shouldSkip("msg-1", "client-b"), "不同订阅者应各自收到一次")
    }

    @Test
    fun `should allow same subscriber for different messages`() {
        val dedup = MessageDeduplicator()

        assertFalse(dedup.shouldSkip("msg-1", "client-a"))
        assertFalse(dedup.shouldSkip("msg-2", "client-a"), "不同消息应各自投递一次")
    }

    @Test
    fun `should track allowed and skipped counts`() {
        val dedup = MessageDeduplicator()

        dedup.shouldSkip("msg-1", "client-a")
        dedup.shouldSkip("msg-1", "client-a")
        dedup.shouldSkip("msg-1", "client-b")

        val (allowed, skipped) = dedup.stats()
        assertEquals(2, allowed, "放行次数应为 2")
        assertEquals(1, skipped, "跳过次数应为 1")
    }

    @Test
    // 低负载下成功记录也必须按时过期。
    fun `should allow a delivered pair again after TTL even below cleanup threshold`() {
        var now = 0L
        val dedup = MessageDeduplicator(windowMillis = 1, maxEntries = 100, monotonicMillis = { now })

        assertFalse(dedup.shouldSkip("msg-1", "client-a"))
        now = 1L

        assertFalse(dedup.shouldSkip("msg-1", "client-a"), "低负载时过期的投递记录也应失效")
    }

    @Test
    // 重复请求共同等待真实写入，成功后复用结果。
    fun `duplicate callers share the actual pending writer result`() {
        val dedup = MessageDeduplicator()
        val writer = Promise.promise<Int>()
        var writes = 0
        val first = dedup.acceptOnce("msg-1", "client-a") { writes++; writer.future() }
        val duplicate = dedup.acceptOnce("msg-1", "client-a") { writes++; Future.succeededFuture(2) }

        assertSame(first, duplicate)
        assertFalse(first.isComplete)
        assertEquals(1, writes)

        writer.complete(7)

        assertEquals(7, first.result())
        assertEquals(7, duplicate.result())
        assertEquals(7, dedup.acceptOnce("msg-1", "client-a") { writes++; Future.succeededFuture(2) }.result())
        assertEquals(1, writes)
    }

    @Test
    // 同步异常和异步失败都须释放身份以允许重试。
    fun `failed and synchronously throwing writers release the pair for retry`() {
        val dedup = MessageDeduplicator()
        val writer = Promise.promise<Int>()
        val failed = dedup.acceptOnce("msg-1", "client-a") { writer.future() }
        val failure = IllegalStateException("write failed")

        writer.fail(failure)

        assertSame(failure, failed.cause())
        val thrown = dedup.acceptOnce("msg-1", "client-a") { throw failure }
        assertSame(failure, thrown.cause())
        assertEquals(1, dedup.acceptOnce("msg-1", "client-a") { Future.succeededFuture(1) }.result())
    }

    @Test
    // 一个目标失败不能撤销另一个目标的成功记录。
    fun `a failed target retry preserves another targets successful acceptance`() {
        val dedup = MessageDeduplicator()
        var firstTargetWrites = 0
        var secondTargetWrites = 0
        dedup.acceptOnce("msg-1", "client-a") { firstTargetWrites++; Future.succeededFuture(1) }
        val failed = dedup.acceptOnce("msg-1", "client-b") {
            secondTargetWrites++
            Future.failedFuture("capacity unavailable")
        }
        assertTrue(failed.failed())

        dedup.acceptOnce("msg-1", "client-a") { firstTargetWrites++; Future.succeededFuture(1) }
        val retried = dedup.acceptOnce("msg-1", "client-b") {
            secondTargetWrites++
            Future.succeededFuture(1)
        }

        assertEquals(1, retried.result())
        assertEquals(1, firstTargetWrites)
        assertEquals(2, secondTargetWrites)
    }

    @Test
    // 重复命中不延长成功记录的保留窗口。
    fun `successful duplicates do not extend the TTL`() {
        var now = 0L
        val dedup = MessageDeduplicator(windowMillis = 100, monotonicMillis = { now })
        var writes = 0
        fun accept() = dedup.acceptOnce("msg-1", "client-a") { Future.succeededFuture(++writes) }

        assertEquals(1, accept().result())
        now = 99L
        assertEquals(1, accept().result())
        now = 100L
        assertEquals(2, accept().result())
    }

    @Test
    // 容量按目标组合计数，写入中和未过期成功项不能被驱逐。
    fun `capacity counts target pairs and never evicts a pending or unexpired success`() {
        var now = 0L
        val dedup = MessageDeduplicator(windowMillis = 100, maxEntries = 2, monotonicMillis = { now })
        val writer = Promise.promise<Int>()
        val pending = dedup.acceptOnce("msg-1", "client-a") { writer.future() }
        dedup.acceptOnce("msg-1", "client-b") { Future.succeededFuture(1) }
        var rejectedWrites = 0

        val full = dedup.acceptOnce("msg-2", "client-a") { rejectedWrites++; Future.succeededFuture(1) }
        assertTrue(full.failed())
        assertEquals(0, rejectedWrites)
        now = 100L
        assertSame(pending, dedup.acceptOnce("msg-1", "client-a") { error("Pending must survive its TTL") })
        assertEquals(1, dedup.acceptOnce("msg-2", "client-a") { Future.succeededFuture(1) }.result())
        writer.complete(2)
        now = 199L
        assertEquals(2, dedup.acceptOnce("msg-1", "client-a") { error("TTL starts at writer completion") }.result())
        now = 200L
        assertEquals(3, dedup.acceptOnce("msg-1", "client-a") { Future.succeededFuture(3) }.result())
    }

    @Test
    // 到期顺序取决于真实完成时间，而非请求进入时间。
    fun `expiry follows writer completion order rather than admission order`() {
        var now = 0L
        val dedup = MessageDeduplicator(windowMillis = 100, maxEntries = 2, monotonicMillis = { now })
        val slowWriter = Promise.promise<Int>()
        dedup.acceptOnce("slow", "client-a") { slowWriter.future() }
        dedup.acceptOnce("fast", "client-a") { Future.succeededFuture(1) }
        now = 90L
        slowWriter.complete(2)

        now = 100L
        assertEquals(3, dedup.acceptOnce("fast", "client-a") { Future.succeededFuture(3) }.result())
        assertEquals(2, dedup.acceptOnce("slow", "client-a") { error("The later completion is still live") }.result())
    }

    @Test
    // 清空后的旧回调不能覆盖同身份的新一代接受。
    fun `clear fails pending callers and an old callback cannot revive the removed entry`() {
        val dedup = MessageDeduplicator(maxEntries = 1)
        val oldWriter = Promise.promise<Int>()
        val oldPending = dedup.acceptOnce("msg-1", "client-a") { oldWriter.future() }

        dedup.clear()

        assertTrue(oldPending.failed())
        val newWriter = Promise.promise<Int>()
        val current = dedup.acceptOnce("msg-1", "client-a") { newWriter.future() }
        oldWriter.complete(9)
        assertFalse(current.isComplete)
        assertSame(current, dedup.acceptOnce("msg-1", "client-a") { error("The replacement is still pending") })
        newWriter.complete(2)
        assertEquals(2, current.result())
        assertEquals(2, dedup.acceptOnce("msg-1", "client-a") { error("Old completion must not replace this result") }.result())
    }

    @Test
    // 取消等待者不能释放仍在进行的真实写入身份。
    fun `cancelling a waiting coroutine keeps the writer pending until its actual completion`() = runBlocking {
        val dedup = MessageDeduplicator()
        val writer = Promise.promise<Int>()
        val accepted = dedup.acceptOnce("msg-1", "client-a") { writer.future() }
        val waiting = launch(start = CoroutineStart.UNDISPATCHED) { accepted.coAwait() }

        waiting.cancelAndJoin()

        assertFalse(accepted.isComplete)
        assertSame(accepted, dedup.acceptOnce("msg-1", "client-a") { error("Cancellation must not start another writer") })
        writer.complete(1)
        assertEquals(1, accepted.coAwait())
        assertEquals(1, dedup.acceptOnce("msg-1", "client-a") { error("The actual success must remain deduplicated") }.result())
    }
}
