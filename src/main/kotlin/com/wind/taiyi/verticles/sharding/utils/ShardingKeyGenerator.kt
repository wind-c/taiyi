package com.wind.taiyi.verticles.sharding.utils

import com.wind.taiyi.utils.TopicMatcher
import java.util.*
import java.util.concurrent.atomic.LongAdder

/**
 * 分片键生成器
 * 负责从MQTT主题过滤器和消息主题生成分片键，支持通配符匹配
 *
 * 分片键沿用通配符前的非空字面层级。没有这类前缀的过滤器使用根分片，
 * 实际投递仍按完整过滤器匹配，包括前导和内部空层级。
 */
class ShardingKeyGenerator(
    internal val shardLevels: Int = 2,
    // 限制最大分片层级，避免计算量过大
    private val maxAllowedShardLevels: Int = 5,
    // 缓存大小限制，防止内存泄漏
    private val maxCacheSize: Int = 10000
) {
    init {
        require(shardLevels in 1..maxAllowedShardLevels) {
            "分片层级必须在1到${maxAllowedShardLevels}之间"
        }
        require(maxCacheSize > 0) {
            "缓存大小必须大于0"
        }
    }

    /**
     * 基于LRU策略的缓存（线程安全）
     * 自动移除最久未使用的条目，避免内存泄漏
     */
    private val potentialShardKeyCache = Collections.synchronizedMap(
        object : LinkedHashMap<String, Set<String>>(
            maxCacheSize,  // initialCapacity（第一个参数）
            0.75f,         // loadFactor（第二个参数）
            true           // accessOrder（第三个参数）
        ) {
            override fun removeEldestEntry(eldest: Map.Entry<String, Set<String>>): Boolean {
                // 超过最大缓存大小时自动移除最久未使用的条目
                return size > maxCacheSize
            }
        }
    )

    /** 缓存访问统计（原子操作，适合高并发） */
    private val cacheHits = LongAdder()
    private val cacheMisses = LongAdder()

    /**
     * 从主题过滤器生成分片键
     * 遇到通配符时截断，确保分片键只基于精确前缀
     */
    fun generateShardKey(topicFilter: String): String {
        return TopicMatcher.extractPrefix(topicFilter, shardLevels).ifEmpty { ROOT_SHARD_KEY }
    }

    /**
     * 从消息主题生成所有可能匹配的分片键
     * 使用LRU缓存提高性能，自动管理内存
     */
    fun generatePotentialShardKeys(topic: String): Set<String> {
        if (topic.isEmpty()) return emptySet()

        // 优先从缓存获取（LRU缓存会自动更新访问顺序）
        potentialShardKeyCache[topic]?.let {
            cacheHits.increment()
            return it
        }

        // 缓存未命中，计算并缓存结果
        cacheMisses.increment()

        return computePotentialShardKeys(topic).also {
            potentialShardKeyCache[topic] = it
        }
    }

    private fun computePotentialShardKeys(topic: String): Set<String> {
        val potentialKeys = mutableSetOf<String>()
        val levels = topic.splitToSequence('/').filter { it.isNotEmpty() }.take(shardLevels)
        var prefix = ""
        for (level in levels) {
            prefix = if (prefix.isEmpty()) level else "$prefix/$level"
            potentialKeys.add(prefix)
        }
        // No subscription assigned to the root shard can match a topic starting with '$'.
        if (!topic.startsWith('$')) potentialKeys.add(ROOT_SHARD_KEY)
        return potentialKeys
    }

    fun validateTopicFilter(topicFilter: String): Boolean = TopicMatcher.isValidTopicFilter(topicFilter)

    /**
     * 清除缓存（用于内存管理或配置更新）
     */
    fun clearCache() {
        potentialShardKeyCache.clear()
        cacheHits.reset()
        cacheMisses.reset()
    }

    /**
     * 获取缓存统计信息（线程安全，包含命中率等关键指标）
     */
    fun getCacheStats(): Map<String, Any> {
        val hits = cacheHits.sum()
        val misses = cacheMisses.sum()
        val totalAccess = hits + misses
        val hitRate = if (totalAccess > 0) {
            String.format("%.1f", hits.toDouble() / totalAccess * 100)
        } else "0.0"

        return mapOf(
            "cacheSize" to potentialShardKeyCache.size,
            "maxCacheSize" to maxCacheSize,
            "cacheHits" to hits,
            "cacheMisses" to misses,
            "totalAccess" to totalAccess,
            "hitRate" to "$hitRate%",
            "shardLevels" to shardLevels,
            "maxAllowedShardLevels" to maxAllowedShardLevels,
            "cacheUsageRate" to String.format("%.1f%%", getCacheUsageRate() * 100)
        )
    }

    /**
     * 获取当前缓存使用率
     */
    fun getCacheUsageRate(): Double {
        return potentialShardKeyCache.size.toDouble() / maxCacheSize
    }

    /**
     * 检查是否需要主动清理缓存（使用率超过80%时建议清理）
     */
    fun shouldCleanCache(): Boolean {
        return getCacheUsageRate() > 0.8
    }

    private companion object {
        // A wildcard cannot be part of a literal shard prefix.
        const val ROOT_SHARD_KEY = "#"
    }
}
