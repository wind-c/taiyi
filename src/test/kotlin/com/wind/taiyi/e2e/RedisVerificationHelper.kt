package com.wind.taiyi.e2e

import redis.clients.jedis.Jedis

/**
 * Redis 验证辅助
 *
 * 使用 Jedis 验证规则引擎是否把消息正确写入 Redis。
 * 每次操作使用独立连接，避免与 Camel spring-redis 组件的连接池状态相互影响。
 */
class RedisVerificationHelper(
    private val host: String,
    private val port: Int,
    private val password: String? = null,
    private val database: Int = 0
) {

    private fun <T> withJedis(block: (Jedis) -> T): T {
        val jedis = Jedis(host, port)
        try {
            password?.let { jedis.auth(it) }
            jedis.select(database)
            return block(jedis)
        } finally {
            jedis.close()
        }
    }

    /** 清理测试用 key */
    fun delete(vararg keys: String) {
        withJedis { jedis -> keys.forEach { jedis.del(it) } }
    }

    /** 读取 string 类型 key 的值 */
    fun get(key: String): String? = withJedis { jedis -> jedis.get(key) }

    /** 读取 hash 全部字段 */
    fun hgetAll(key: String): Map<String, String> = withJedis { jedis ->
        jedis.hgetAll(key).mapValues { it.value }
    }

    /** 读取 list 全部元素 */
    fun lrange(key: String, start: Long = 0, end: Long = -1): List<String> = withJedis { jedis ->
        jedis.lrange(key, start, end)
    }

    /** 读取 set 全部成员 */
    fun smembers(key: String): Set<String> = withJedis { jedis -> jedis.smembers(key) }

    /** key 是否存在 */
    fun exists(key: String): Boolean = withJedis { jedis -> jedis.exists(key) }

    /**
     * 轮询等待 key 的值等于期望值
     */
    fun awaitValue(
        key: String,
        expected: String,
        timeoutMs: Long = E2eTestConfig.TEST_TIMEOUT_MS,
        intervalMs: Long = E2eTestConfig.POLL_INTERVAL_MS
    ): String? {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            val v = get(key)
            if (v == expected) return v
            Thread.sleep(intervalMs)
        }
        return null
    }

    /**
     * 轮询等待 hash 中出现指定字段值
     */
    fun awaitHashField(
        key: String,
        field: String,
        expected: String,
        timeoutMs: Long = E2eTestConfig.TEST_TIMEOUT_MS,
        intervalMs: Long = E2eTestConfig.POLL_INTERVAL_MS
    ): String? {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            val v = hgetAll(key)[field]
            if (v == expected) return v
            Thread.sleep(intervalMs)
        }
        return null
    }

    /**
     * 轮询等待 list 长度达到指定值
     */
    fun awaitListSize(
        key: String,
        expectedSize: Int,
        timeoutMs: Long = E2eTestConfig.TEST_TIMEOUT_MS,
        intervalMs: Long = E2eTestConfig.POLL_INTERVAL_MS
    ): Int {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            val size = withJedis { jedis -> jedis.llen(key) }
            if (size >= expectedSize) return size.toInt()
            Thread.sleep(intervalMs)
        }
        return 0
    }
}
