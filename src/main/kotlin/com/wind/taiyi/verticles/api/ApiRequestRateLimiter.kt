package com.wind.taiyi.verticles.api

import com.wind.taiyi.config.HttpRateLimitConfig
import io.vertx.core.Vertx
import io.vertx.core.shareddata.Shareable

/** One bounded request budget per Vert.x owner, retained across API redeployments. */
internal class ApiRequestRateLimiter private constructor(
    private val policy: HttpRateLimitConfig,
    private val nanoTime: () -> Long
) : Shareable {
    private val capacity = policy.burstSize.toLong() * NANOS_PER_TOKEN
    private var credit = capacity
    private var lastRefill = nanoTime()

    /** Zero admits one request; a positive value is the Retry-After delay in whole seconds. */
    @Synchronized
    fun tryAcquire(): Long {
        if (!policy.enabled) return 0
        val now = nanoTime()
        val elapsed = now - lastRefill
        if (elapsed > 0) {
            val missing = capacity - credit
            val rate = policy.requestsPerSecond.toLong()
            val nanosToFull = (missing + rate - 1) / rate
            // Cap before multiplying so even Int.MAX_VALUE policies cannot overflow.
            credit = if (elapsed >= nanosToFull) capacity else credit + elapsed * rate
            lastRefill = now
        }
        if (credit >= NANOS_PER_TOKEN) {
            credit -= NANOS_PER_TOKEN
            return 0
        }
        val rate = policy.requestsPerSecond.toLong()
        val waitNanos = (NANOS_PER_TOKEN - credit + rate - 1) / rate
        return (waitNanos + NANOS_PER_TOKEN - 1) / NANOS_PER_TOKEN
    }

    companion object {
        private const val NANOS_PER_TOKEN = 1_000_000_000L
        private const val MAP_NAME = "taiyi.api.request.rate.limit"
        private const val POLICY_KEY = "policy"

        fun configure(vertx: Vertx, config: HttpRateLimitConfig, nanoTime: () -> Long): ApiRequestRateLimiter {
            val errors = config.validationErrors()
            require(errors.isEmpty()) { errors.joinToString("; ") }
            val policy = if (config.enabled) config else HttpRateLimitConfig(false, 0, 0)
            val policies = vertx.sharedData().getLocalMap<String, ApiRequestRateLimiter>(MAP_NAME)
            val candidate = ApiRequestRateLimiter(policy, nanoTime)
            return (policies.putIfAbsent(POLICY_KEY, candidate) ?: candidate).also {
                require(it.policy == policy) { "API rate limit policy is already configured differently for this Vert.x instance" }
            }
        }
    }
}
