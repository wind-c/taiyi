package com.wind.taiyi.utils

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * 令牌桶接口
 */
interface RateLimiter {
    fun tryAcquire(): Boolean
    fun isExceedRejectThreshold(): Boolean
    fun reset()
    fun getConsecutiveRejectCount(): Int
    fun getMaxTokensPerSecond(): Int
}

/**
 * 空实现的限流组件（当enabled=false时使用，无任何开销）
 */
class NoOpRateLimiter : RateLimiter {
    override fun tryAcquire(): Boolean = true // 永远允许通过
    override fun isExceedRejectThreshold(): Boolean = false // 永远不触发拒绝
    override fun reset() = Unit // 空操作
    override fun getConsecutiveRejectCount() = 0
    override fun getMaxTokensPerSecond() = 0
}

/**
 * 实际令牌桶实现（带限流逻辑）
 */
class TokenBucketRateLimiter(
    private val maxTokensPerSecond: Int,
    private val rejectThreshold: Int = 3
) : RateLimiter {
    private val tokenBucket = AtomicInteger(maxTokensPerSecond)
    private val lastRefillTime = AtomicLong(System.currentTimeMillis())
    private val consecutiveRejectCount = AtomicInteger(0)
    override fun getConsecutiveRejectCount() = consecutiveRejectCount.get()

    override fun getMaxTokensPerSecond() = maxTokensPerSecond

    override fun isExceedRejectThreshold(): Boolean = consecutiveRejectCount.get() >= rejectThreshold

    override fun tryAcquire(): Boolean {
        refillTokens()
        val remainingTokens = tokenBucket.decrementAndGet()
        return if (remainingTokens >= 0) {
            consecutiveRejectCount.set(0)
            true
        } else {
            tokenBucket.incrementAndGet()
            consecutiveRejectCount.incrementAndGet()
            false
        }
    }

    override fun reset() {
        tokenBucket.set(maxTokensPerSecond)
        lastRefillTime.set(System.currentTimeMillis())
        consecutiveRejectCount.set(0)
    }

    private fun refillTokens() {
        val now = System.currentTimeMillis()
        val lastTime = lastRefillTime.get()
        val elapsedMs = now - lastTime
        if (elapsedMs >= 100) { // 每100ms补充一次
            val refillCount = (elapsedMs / 1000.0 * maxTokensPerSecond).toInt()
              .coerceAtMost(maxTokensPerSecond)
            tokenBucket.set((tokenBucket.get() + refillCount).coerceAtMost(maxTokensPerSecond))
            lastRefillTime.set(now)
        }
    }

}

