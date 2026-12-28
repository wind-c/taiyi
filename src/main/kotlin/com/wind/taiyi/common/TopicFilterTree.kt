package com.wind.taiyi.common

import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArraySet
import java.util.concurrent.atomic.AtomicReference

/**
 * MQTT 主题过滤器树，高并发线程安全
 * 支持 MQTT 通配符：+ (单级通配符) 和 # (多级通配符)
 * 线程安全，高性能查找和匹配，符合 MQTT 协议标准
 */
class TopicFilterTree<T> {
    private val logger = LoggerFactory.getLogger(TopicFilterTree::class.java)
    private val root = TopicNode<T>()

    companion object {
        private const val SINGLE_LEVEL_WILDCARD = "+"
        private const val MULTI_LEVEL_WILDCARD = "#"
        private const val TOPIC_SEPARATOR = "/"
    }

    /**
     * 主题树节点
     */
    class TopicNode<T> {
        // 主题过滤器
        @Volatile
        var topicFilter: String? = null
        // topicFilter 的同步锁（非热路径，无性能问题）
        private val topicFilterLock = Any()

        // 子节点映射：主题级别 -> 子节点
        val children = ConcurrentHashMap<String, TopicNode<T>>()

        // 使用AtomicReference实现无锁同步
        private val plusNode = AtomicReference<TopicNode<T>?>(null)
        private val hashNode = AtomicReference<TopicNode<T>?>(null)

        // 对外提供解包后的只读属性
        val plusNodeValue: TopicNode<T>? get() = plusNode.get()
        val hashNodeValue: TopicNode<T>? get() = hashNode.get()

        // 存储在此节点的订阅者 - CopyOnWriteArraySet 保证线程安全
        val subscribers = CopyOnWriteArraySet<T>()
        // 是否为叶子节点（有订阅者）
        val isLeaf: Boolean get() = subscribers.isNotEmpty()
        // 是否为空节点（适配 AtomicReference 的 get() 方法）
        val isEmpty: Boolean get() = subscribers.isEmpty() &&
                children.isEmpty() && plusNode.get() == null && hashNode.get() == null

        /**
         * 无锁获取/创建 plusNode（优化版）
         * 核心：AtomicReference + CAS + 循环重试，无阻塞
         */
        fun getOrCreatePlusNode(): TopicNode<T> {
            var node = plusNode.get()
            while (node == null) {
                val newNode = TopicNode<T>()
                if (plusNode.compareAndSet(null, newNode)) {
                    node = newNode
                } else {
                    node = plusNode.get()
                }
            }
            return node
        }

        /**
         * 无锁获取/创建 hashNode（优化版）
         */
        fun getOrCreateHashNode(): TopicNode<T> {
            var node = hashNode.get()
            while (node == null) {
                val newNode = TopicNode<T>()
                if (hashNode.compareAndSet(null, newNode)) {
                    node = newNode
                } else {
                    node = hashNode.get()
                }
            }
            return node
        }

        /**
         * 线程安全地设置 topicFilter（非热路径，保留 synchronized 无性能问题）
         */
        fun setTopicFilterIfAbsent(filter: String) {
            if (topicFilter.isNullOrEmpty()) {
                synchronized(topicFilterLock) {
                    if (topicFilter.isNullOrEmpty()) topicFilter = filter
                }
            }
        }

        /**
         * 原子化清空 plusNode（适配清理逻辑）
         */
        fun clearPlusNode() {
            plusNode.set(null)
        }

        /**
         * 原子化清空 hashNode（适配清理逻辑）
         */
        fun clearHashNode() {
            hashNode.set(null)
        }
    }

    /**
     * 保留 MQTT 主题中的空层级，包括前导、连续和末尾的分隔符。
     */
    private fun splitTopicSafely(topic: String): List<String> =
        if (topic.isEmpty()) {
            emptyList()
        } else {
            topic.split(TOPIC_SEPARATOR)
        }

    /**
     * 添加主题过滤器和对应的订阅者
     * @param topicFilter MQTT 主题过滤器（支持通配符）
     * @param subscriber 订阅者
     * @param mergeStrategy 合并策略（可选）
     * @return 是否成功添加
     */
    fun addSubscription(
        topicFilter: String,
        subscriber: T,
        mergeStrategy: ((T, MutableSet<T>) -> Boolean)? = null
    ): Boolean {
        val levels = splitTopicSafely(topicFilter)
        var currentNode = root

        for (level in levels) {
            currentNode = when (level) {
                SINGLE_LEVEL_WILDCARD -> {
                    // 单级通配符 - 使用线程安全的方法
                    currentNode.getOrCreatePlusNode()
                }
                MULTI_LEVEL_WILDCARD -> {
                    // 多级通配符 - 使用线程安全的方法
                    currentNode.getOrCreateHashNode()
                }
                else -> {
                    // 普通主题级别 - computeIfAbsent 是原子操作
                    currentNode.children.computeIfAbsent(level) { TopicNode() }
                }
            }
        }

        // 线程安全地设置 topicFilter
        currentNode.setTopicFilterIfAbsent(topicFilter)
        // 使用外部传入的合并策略
        mergeStrategy?.let {
            if (it(subscriber, currentNode.subscribers)) return true
        }

        // 添加订阅者 - CopyOnWriteArraySet.add() 是线程安全的
        return currentNode.subscribers.add(subscriber)
    }

    /**
     * 移除主题过滤器的订阅者
     * @param topicFilter MQTT 主题过滤器
     * @param subscriber 订阅者
     * @return 是否成功移除
     */
    fun removeSubscription(topicFilter: String, subscriber: T): Boolean {
        val levels = splitTopicSafely(topicFilter)
        val nodePath = mutableListOf<Pair<TopicNode<T>, String?>>().apply {
            add(Pair(root, null))
        }
        var currentNode = root

        // 找到目标节点（修复：使用解包后的 plusNodeValue/hashNodeValue）
        for (level in levels) {
            currentNode = when (level) {
                SINGLE_LEVEL_WILDCARD -> currentNode.plusNodeValue
                MULTI_LEVEL_WILDCARD -> currentNode.hashNodeValue
                else -> currentNode.children[level]
            } ?: return false

            nodePath.add(Pair(currentNode, level))
        }

        // CopyOnWriteArraySet.remove() 是线程安全的
        val removed = currentNode.subscribers.remove(subscriber)

        // 清理空节点（优化内存使用）
        if (removed && currentNode.subscribers.isEmpty()) {
            cleanupEmptyNodes(levels, nodePath)
        }

        return removed
    }

    /**
     * 移除主题过滤器的订阅者
     * @param topicFilter MQTT 主题过滤器
     * @param predicate 订阅者断言
     * @return 是否成功移除
     */
    fun removeSubscriptionIf(topicFilter: String, predicate: (T) -> Boolean): Boolean {
        val levels = splitTopicSafely(topicFilter)
        val nodePath = mutableListOf<Pair<TopicNode<T>, String?>>().apply {
            add(Pair(root, null))
        }
        var currentNode = root

        // 找到目标节点
        for (level in levels) {
            currentNode = when (level) {
                SINGLE_LEVEL_WILDCARD -> currentNode.plusNodeValue
                MULTI_LEVEL_WILDCARD -> currentNode.hashNodeValue
                else -> currentNode.children[level]
            } ?: return false

            nodePath.add(Pair(currentNode, level))
        }

        val removed = currentNode.subscribers.removeIf(predicate)
        // 清理空节点
        if (removed && currentNode.subscribers.isEmpty()) {
            cleanupEmptyNodes(levels, nodePath)
        }

        return removed
    }

    /**
     * 获取指定订阅主题过滤器的所有订阅者
     * @param topicFilter 主题过滤器
     * @return 订阅者集合
     */
    fun getExactSubscribers(topicFilter: String): Set<T> {
        val levels = splitTopicSafely(topicFilter)
        var currentNode = root

        for (level in levels) {
            currentNode = when (level) {
                SINGLE_LEVEL_WILDCARD -> currentNode.plusNodeValue
                MULTI_LEVEL_WILDCARD -> currentNode.hashNodeValue
                else -> currentNode.children[level]
            } ?: return emptySet()
        }

        return currentNode.subscribers.toSet()
    }

    /**
     * 清理空节点
     * 注意：此方法需要在外部确保线程安全
     */
    private fun cleanupEmptyNodes(levels: List<String>, nodePath: List<Pair<TopicNode<T>, String?>>) {
        for (i in levels.size downTo 1) {
            val (currentNode, _) = nodePath[i]
            val (parentNode, _) = nodePath[i - 1]
            val level = levels[i - 1]

            // 如果节点为空且没有子节点，则从父节点移除
            if (currentNode.isEmpty) {
                when (level) {
                    SINGLE_LEVEL_WILDCARD -> {
                        synchronized(parentNode) {
                            // 双重检查，确保节点仍然为空
                            if (currentNode.isEmpty) {
                                parentNode.clearPlusNode()
                            }
                        }
                    }
                    MULTI_LEVEL_WILDCARD -> {
                        synchronized(parentNode) {
                            if (currentNode.isEmpty) {
                                parentNode.clearHashNode()
                            }
                        }
                    }
                    else -> {
                        if (currentNode.isEmpty) {
                            parentNode.children.remove(level)
                        }
                    }
                }
//                logger.debug("Cleaned up empty node for level: $level")
            } else {
                break // 如果节点不为空，停止清理
            }
        }
    }

    /**
     * 查找匹配指定发布主题的所有订阅者
     * @param topic 实际的 MQTT 主题（不含通配符）
     * @return 匹配的订阅者Map<订阅者,匹配的过滤器列表>
     *
     * 匹配结果使用 List 而非 Set：同一个订阅者的多个过滤器天然互不相同
     * （每个过滤器对应树中唯一的节点），去重没有意义；而 LinkedHashSet
     * 每次都要额外分配 Set+HashMap+表+节点四个对象 —— 在 20 个订阅者的
     * 典型场景下，这是每条消息约 4 KB 的纯分配开销。
     */
    fun findMatchingSubscribers1(topic: String): MutableMap<T, MutableList<String>> {
        val levels = splitTopicSafely(topic)
        val result = mutableMapOf<T, MutableList<String>>()

        findMatches(levels) { node ->
            reassemble(result, node)
        }
        return result
    }

    /**
     * 把匹配结果直接聚合到调用方提供的累加器中。
     *
     * 与 [findMatchingSubscribers1] 的区别是**不产生任何结果容器**：
     * 累加器可由调用方按线程复用，因此每条消息的匹配不再需要
     * 1 个 Map + 每订阅者 1 个列表。
     *
     * @param topic 实际的 MQTT 主题（不含通配符）
     * @param acc 累加器（调用前会先 reset）
     */
    fun findMatchingSubscribersInto(topic: String, acc: SubscriberMatchAccumulator<T>) {
        val levels = splitTopicSafely(topic)
        acc.reset()

        findMatches(levels) { node ->
            val filter = node.topicFilter ?: return@findMatches
            node.subscribers.forEach { acc.add(it, filter) }
        }
    }

    /**
     * 获取匹配发布主题的所有订阅者
     * @param topic 实际的 MQTT 主题（不含通配符）
     * @return 所有订阅者集合Set<订阅者>
     */
    fun findMatchingSubscribers2(topic: String): Set<T> {
        val result = mutableSetOf<T>()
        val levels = splitTopicSafely(topic)
        findMatches(levels) { node ->
            reassemble(result, node)
        }
        return result
    }

    /**
     * 获取匹配发布主题的所有订阅者
     * @param topic 实际的 MQTT 主题（不含通配符）
     * @param handle 外部处理函数
     */
    fun findMatchingSubscribers3(topic: String, handle: (TopicNode<T>) -> Unit) {
        val levels = splitTopicSafely(topic)
        findMatches(levels, handle)
    }

    /**
     * 按订阅者组装匹配的订阅主题列表
     * 针对1个发布主题，可能有多个订阅者的多个订阅主题与之匹配
     */
    private fun reassemble(matches: MutableMap<T, MutableList<String>>, node: TopicNode<T>) {
        node.subscribers.forEach {
            // 容量 1：绝大多数订阅者只匹配到一个过滤器，避免 ArrayList 默认容量 10 的浪费
            matches.computeIfAbsent(it) { ArrayList<String>(1) }.add(node.topicFilter ?: return@forEach)
        }
    }

    /**
     * 把匹配的订阅者组装在1个集合中
     */
    private fun reassemble(matches: MutableSet<T>, node: TopicNode<T>) {
        matches.addAll(node.subscribers)
    }

    /** A null level means a deferred '#' match needs no further traversal. */
    private data class MatchBranch<T>(val node: TopicNode<T>, val level: Int?)

    private fun findMatches(levels: List<String>, handle: (TopicNode<T>) -> Unit) {
        var node = root
        var levelIndex = 0
        var pending: ArrayDeque<MatchBranch<T>>? = null

        while (true) {
            if (levelIndex == levels.size) {
                if (node.isLeaf) handle(node)
                // "a/#" also matches "a", with zero levels remaining.
                if (levelIndex > 0) node.hashNodeValue?.takeIf { it.isLeaf }?.let(handle)
            } else {
                val level = levels[levelIndex]
                val exact = node.children[level]
                val allowWildcards = levelIndex > 0 || !level.startsWith('$')
                val plus = if (allowWildcards) node.plusNodeValue else null
                val hash = if (allowWildcards) node.hashNodeValue else null
                val next = exact ?: plus

                if (next != null) {
                    if (hash != null || (exact != null && plus != null)) {
                        val branches = pending ?: ArrayDeque<MatchBranch<T>>().also { pending = it }
                        // Defer '#' before '+' so exact matches come first, then '+', then '#'.
                        if (hash != null) branches.addLast(MatchBranch(hash, null))
                        if (exact != null && plus != null) branches.addLast(MatchBranch(plus, levelIndex + 1))
                    }
                    node = next
                    levelIndex++
                    continue
                }
                if (hash?.isLeaf == true) handle(hash)
            }

            while (true) {
                val branch = pending?.removeLastOrNull() ?: return
                val nextLevel = branch.level
                if (nextLevel != null) {
                    node = branch.node
                    levelIndex = nextLevel
                    break
                }
                if (branch.node.isLeaf) handle(branch.node)
            }
        }
    }

    /**
     * 获取所有订阅者
     */
    fun getAllSubscribers(): Set<T> {
        val allSubscribers = mutableSetOf<T>()
        visitNodes { node, _ -> allSubscribers.addAll(node.subscribers) }
        return allSubscribers
    }

    private inline fun visitNodes(visit: (TopicNode<T>, Int) -> Unit) {
        val pending = ArrayDeque<Pair<TopicNode<T>, Int>>()
        pending.addLast(root to 0)
        while (pending.isNotEmpty()) {
            val (node, depth) = pending.removeLast()
            visit(node, depth)
            val childDepth = depth + 1
            node.hashNodeValue?.let { pending.addLast(it to childDepth) }
            node.plusNodeValue?.let { pending.addLast(it to childDepth) }
            for (child in node.children.values.toMutableList().asReversed()) {
                pending.addLast(child to childDepth)
            }
        }
    }

    /**
     * 清空所有订阅
     */
    fun clear() {
        root.children.clear()
        root.clearPlusNode()
        root.clearHashNode()
        root.subscribers.clear()
        logger.info("Topic filter tree cleared")
    }

    /**
     * 获取订阅统计信息
     */
    fun getStats(): TopicTreeStats {
        var nodeCount = 0
        var subscriberCount = 0
        var maxDepth = 0

        visitNodes { node, depth ->
            nodeCount++
            subscriberCount += node.subscribers.size
            maxDepth = maxOf(maxDepth, depth)
        }

        return TopicTreeStats(nodeCount, subscriberCount, maxDepth)
    }
}

/**
 * 主题树统计信息
 */
data class TopicTreeStats(
    val nodeCount: Int,
    val subscriberCount: Int,
    val maxDepth: Int
) {
    override fun toString(): String {
        return "TopicTreeStats(nodes=$nodeCount, subscribers=$subscriberCount, maxDepth=$maxDepth)"
    }
}

