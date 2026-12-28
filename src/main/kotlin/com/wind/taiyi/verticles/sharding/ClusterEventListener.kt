package com.wind.taiyi.verticles.sharding

import kotlinx.coroutines.CoroutineScope
import java.util.UUID

data class ClusterNodeIdentity(val nodeId: String, val bootId: UUID)

/**
 * 集群事件监听器接口
 * 抽象不同集群管理器的节点事件监听
 */
interface ClusterEventListener {

    /**
     * 启动集群事件监听
     */
    fun start(
        coroutineScope: CoroutineScope,
        onNodeJoined: suspend (ClusterNodeIdentity) -> Unit,
        onNodeLeft: suspend (ClusterNodeIdentity) -> Unit
    )

    /**
     * 停止集群事件监听
     */
    suspend fun stop()

    /**
     * 获取当前节点ID
     */
    fun getCurrentNodeId(): String

    /**
     * 获取集群中的所有节点
     */
    fun getClusterNodes(): Set<String>

    /** When available, return one discovery snapshot including each node's current process ID. */
    fun getClusterNodeBoots(): Map<String, UUID>? = null
}
