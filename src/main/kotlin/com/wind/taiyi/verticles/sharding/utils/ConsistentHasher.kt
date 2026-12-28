package com.wind.taiyi.verticles.sharding.utils

import com.googlecode.concurrentlinkedhashmap.ConcurrentLinkedHashMap
import java.util.Collections
import java.util.TreeMap
import kotlin.math.abs

/**
 * 一致性哈希管理器。成员、哈希环及其有界路由缓存随拓扑快照一起发布。
 */
class ConsistentHasher(
    private val virtualNodeCount: Int = 100,
    private val maxVirtualNodesPerNode: Int = 300
) {
    init {
        require(virtualNodeCount in 1..maxVirtualNodesPerNode) {
            "虚拟节点数量必须在1到${maxVirtualNodesPerNode}之间"
        }
    }

    @Volatile
    private var current = Snapshot(emptySet(), virtualNodeCount)

    internal fun snapshot(): Snapshot = current

    fun addNode(nodeId: String) = addNodes(listOf(nodeId))

    fun removeNode(nodeId: String) = removeNodes(listOf(nodeId))

    @Synchronized
    fun addNodes(nodeIds: Collection<String>) {
        replaceNodes(current.nodes + nodeIds)
    }

    @Synchronized
    fun removeNodes(nodeIds: Collection<String>) {
        replaceNodes(current.nodes - nodeIds)
    }

    @Synchronized
    fun replaceNodes(nodeIds: Set<String>) {
        if (nodeIds == current.nodes) return
        require(nodeIds.none(String::isBlank)) { "节点ID不能为空" }
        current = Snapshot(nodeIds, virtualNodeCount)
    }

    fun getNode(shardKey: String): String? = current.getNode(shardKey)

    fun getAllNodes(): Set<String> = current.nodes

    fun getVirtualNodeCount(): Int = virtualNodeCount

    fun getNodeCount(): Int = current.nodes.size

    fun getRingSize(): Int = current.ringSize

    fun clear() = replaceNodes(emptySet())

    fun getShardDistribution(): Map<String, Int> = current.getShardDistribution()

    fun clearShardCache() = current.clearShardCache()

    fun getStats(): Map<String, Any> {
        val snapshot = current
        val nodeCount = snapshot.nodes.size
        return mapOf(
            "nodeCount" to nodeCount,
            "virtualNodeCount" to virtualNodeCount,
            "ringSize" to snapshot.ringSize,
            "cachedShards" to snapshot.cachedShards,
            "averageVirtualNodesPerNode" to if (nodeCount == 0) 0 else snapshot.ringSize / nodeCount
        )
    }

    internal class Snapshot(nodeIds: Set<String>, virtualNodeCount: Int) {
        val nodes: Set<String> = Collections.unmodifiableSet(nodeIds.toSet())

        private val hashRing = TreeMap<Long, String>().apply {
            for (nodeId in nodes.sorted()) {
                val salt = nodeId.hashCode().toLong() and 0xFFFFFFFFL
                repeat(virtualNodeCount) { index ->
                    // 固定虚拟节点发生哈希冲突时的归属，避免节点发现顺序影响路由。
                    putIfAbsent(murmur3Hash("$nodeId:$index:$salt"), nodeId)
                }
            }
        }
        private val shardToNode = ConcurrentLinkedHashMap.Builder<String, String>()
            .maximumWeightedCapacity(MAX_CACHED_SHARDS)
            .build()

        val ringSize: Int get() = hashRing.size
        val cachedShards: Int get() = shardToNode.size

        fun getNode(shardKey: String): String? {
            if (shardKey.isBlank() || hashRing.isEmpty()) return null
            shardToNode[shardKey]?.let { return it }

            val hash = murmur3Hash(shardKey)
            val node = (hashRing.ceilingEntry(hash) ?: hashRing.firstEntry()).value
            return shardToNode.putIfAbsent(shardKey, node) ?: node
        }

        fun getShardDistribution(): Map<String, Int> = shardToNode.values.groupingBy { it }.eachCount()

        fun clearShardCache() = shardToNode.clear()
    }

    private companion object {
        const val MAX_CACHED_SHARDS = 10_000L

        /**
         * 自定义MurmurHash3实现（32位版本）
         * 不依赖外部库，确保独立可用
         */
        private fun murmur3Hash(key: String): Long {
            val data = key.toByteArray(Charsets.UTF_8)
            val seed = 0x9747b28cL
            val m = 0x5bd1e995L
            val r = 24

            var length = data.size
            var h = seed xor length.toLong()
            var index = 0

            // 处理4字节块
            while (length >= 4) {
                var k = data[index++].toLong() and 0xFF
                k = k or (data[index++].toLong() and 0xFF shl 8)
                k = k or (data[index++].toLong() and 0xFF shl 16)
                k = k or (data[index++].toLong() and 0xFF shl 24)

                k *= m
                k = k xor (k ushr r)
                k *= m

                h *= m
                h = h xor k

                length -= 4
            }

            // 处理剩余字节
            when (length) {
                3 -> h = h xor (data[index + 2].toLong() and 0xFF shl 16)
                2 -> h = h xor (data[index + 1].toLong() and 0xFF shl 8)
                1 -> h = h xor (data[index].toLong() and 0xFF)
            }

            h = h xor (h ushr 13)
            h *= m
            h = h xor (h ushr 15)

            // 返回绝对值，确保哈希值为正数
            return abs(h)
        }
    }
}
