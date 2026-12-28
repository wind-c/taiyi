package com.wind.taiyi.verticles.sharding

import io.vertx.core.AsyncResult
import io.vertx.core.Future
import io.vertx.core.Promise
import java.util.ArrayDeque

/**
 * 跨节点投递去重器。
 *
 * ## 为什么需要
 *
 * 分片模式下，消息按 topic 的**所有潜在分片键**路由到各自的 owner 节点
 * （见 [resolveResponsibleNodes]）。不同 owner 持有不同的匹配订阅，这是正确语义。
 *
 * 但当**同一个 clientId 订阅了多个 topicFilter，且这些 filter 的 owner 节点不同**时，
 * 该 clientId 会同时登记在多个 owner 的订阅树里 —— 消息经各 owner 转发后，
 * 同一订阅者会收到多次。
 *
 * MQTT 3.1.1 §3.8.4 允许为每个匹配的订阅各投递一份，但绝大多数 broker（含 Emqx/HiveMQ）
 * 对同一 clientId 去重后只投递一次，业务侧也普遍按"一次订阅一次投递"预期。
 *
 * 去重发生在**最终节点**（订阅者所在节点）：同一条消息经不同 owner 路径到达时，
 * 携带相同的消息唯一 ID。并发重复请求共享实际写入结果，只有写入成功才保留去重记录。
 *
 * 成功记录从实际完成时起保留一个短窗口（默认 10 秒）。容量按消息与订阅者组合计数，
 * 满时拒绝新组合，不驱逐仍在写入或窗口内的记录。这不提供跨进程重启的持久去重保证。
 */
class MessageDeduplicator(
    private val windowMillis: Long = 10_000L,
    private val maxEntries: Int = 100_000,
    private val monotonicMillis: () -> Long = { System.nanoTime() / 1_000_000 }
) {
    private data class DeliveryKey(val messageKey: String, val subscriberId: String)

    private sealed interface Entry {
        val future: Future<Int>
    }

    private class Pending : Entry {
        val completion = Promise.promise<Int>()
        override val future: Future<Int> = completion.future()
    }

    private class Completed(
        val key: DeliveryKey,
        override val future: Future<Int>,
        val completedAt: Long
    ) : Entry

    private val lock = Any()
    private val entries = HashMap<DeliveryKey, Entry>()
    private val expirations = ArrayDeque<Completed>()
    private var skipped = 0L
    private var allowed = 0L

    init {
        require(windowMillis > 0) { "Deduplication window must be positive" }
        require(maxEntries > 0) { "Deduplication capacity must be positive" }
    }

    /**
     * 同一组合共享实际 writer Future 的结果；等待者取消不改变 writer 的所有权。
     * action 与 Promise 的完成均在锁外执行，避免重入回调持有缓存锁。
     */
    fun acceptOnce(messageKey: String, subscriberId: String, action: () -> Future<Int>): Future<Int> {
        val key = DeliveryKey(messageKey, subscriberId)
        val pending = synchronized(lock) {
            cleanupExpired(monotonicMillis())
            entries[key]?.let {
                skipped++
                return it.future
            }
            if (entries.size >= maxEntries) {
                return Future.failedFuture("Message deduplication capacity exhausted (maxEntries=$maxEntries)")
            }
            Pending().also {
                entries[key] = it
                allowed++
            }
        }

        val writer = runCatching(action).getOrElse { failure ->
            settle(key, pending, Future.failedFuture(failure))
            return pending.future
        }
        writer.onComplete { outcome -> settle(key, pending, outcome) }
        return pending.future
    }

    private fun settle(key: DeliveryKey, pending: Pending, outcome: AsyncResult<Int>) {
        val ownsEntry = synchronized(lock) {
            if (entries[key] !== pending) {
                false
            } else {
                if (outcome.succeeded()) {
                    val completed = Completed(key, pending.future, monotonicMillis())
                    entries[key] = completed
                    expirations.addLast(completed)
                } else {
                    entries.remove(key)
                }
                true
            }
        }
        if (ownsEntry) {
            if (outcome.succeeded()) pending.completion.tryComplete(outcome.result())
            else pending.completion.tryFail(outcome.cause())
        }
    }

    /**
     * 判断该订阅者是否已被此消息投递过，并立即记为成功。
     * 实际异步写入必须使用 [acceptOnce]，以便失败时允许重试。
     *
     * @param messageKey 消息唯一 ID
     * @param subscriberId 订阅者 clientId
     * @return true 表示应跳过（已投递过）
     */
    fun shouldSkip(messageKey: String, subscriberId: String): Boolean = synchronized(lock) {
        val now = monotonicMillis()
        cleanupExpired(now)
        val key = DeliveryKey(messageKey, subscriberId)
        if (entries.containsKey(key)) {
            skipped++
            return@synchronized true
        }
        check(entries.size < maxEntries) { "Message deduplication capacity exhausted (maxEntries=$maxEntries)" }
        val completed = Completed(key, Future.succeededFuture(1), now)
        entries[key] = completed
        expirations.addLast(completed)
        allowed++
        false
    }

    /** 完成顺序与单调时钟顺序一致，队列大小始终不超过记录容量。调用方持有锁。 */
    private fun cleanupExpired(now: Long) {
        while (expirations.isNotEmpty()) {
            val completed = expirations.first
            if (now - completed.completedAt < windowMillis) break
            expirations.removeFirst()
            if (entries[completed.key] === completed) entries.remove(completed.key)
        }
    }

    /** 统计信息：允许投递数、跳过（去重）数 */
    fun stats(): Pair<Long, Long> = synchronized(lock) { allowed to skipped }

    /** 清空记录并终结等待者；旧 writer 的回调不能恢复已删除的记录。 */
    fun clear() {
        val pending = synchronized(lock) {
            val completions = entries.values.mapNotNull { (it as? Pending)?.completion }
            entries.clear()
            expirations.clear()
            completions
        }
        pending.forEach { it.tryFail(IllegalStateException("Message deduplicator cleared")) }
    }
}
