package com.wind.taiyi.common

/**
 * 订阅匹配结果聚合器（可复用）。
 *
 * 订阅树匹配的结果需要**按客户端聚合**：同一个客户端可能订阅了多个过滤器，
 * 而投递时必须只发一条消息（QoS 取所有匹配过滤器中的最小值）。
 *
 * 聚合结果每条消息都要用一次。若每次都新建容器，20 个订阅者就意味着
 * 每条消息 1 个 Map + 20 个列表对象 —— 实测这是本地分发路径最大的分配来源
 * （20 订阅者场景约 1.6 KB/消息）。
 *
 * 本类把容器复用于线程（调用方通过 ThreadLocal 持有实例），
 * 因此稳态下每条消息不再产生任何聚合相关的分配。
 *
 * 注意：实例**不可重入** —— [reset] 会清空上一轮的结果。
 */
class SubscriberMatchAccumulator<T> {

    /** clientId -> 该客户端在 [clients] 中的下标 */
    private val clientIndex = HashMap<T, Int>()

    /** 本轮匹配到的客户端（按首次出现顺序） */
    private val clients = ArrayList<T>()

    /** 与 [clients] 一一对应的过滤器列表（内层列表会被复用） */
    private val filterLists = ArrayList<ArrayList<String>>()

    /** 本轮已聚合的客户端数量 */
    var size: Int = 0
        private set

    /**
     * 清空上一轮结果。
     * 已分配的容器（哈希表、数组、内层列表）全部保留以便复用。
     */
    fun reset() {
        clientIndex.clear()
        clients.clear()
        for (list in filterLists) {
            list.clear()
        }
        size = 0
    }

    /**
     * 记录一次匹配：客户端 [client] 匹配到了过滤器 [filter]。
     */
    fun add(client: T, filter: String) {
        val existing = clientIndex[client]
        if (existing != null) {
            filterLists[existing].add(filter)
            return
        }

        val idx = size
        size = idx + 1
        clientIndex[client] = idx
        clients.add(client)

        val list = if (idx < filterLists.size) {
            filterLists[idx]
        } else {
            ArrayList<String>(1).also { filterLists.add(it) }
        }
        list.add(filter)
    }

    /**
     * 第 [index] 个匹配到的客户端 ID。
     */
    fun clientAt(index: Int): T = clients[index]

    /**
     * 第 [index] 个客户端匹配到的过滤器列表。
     */
    fun filtersAt(index: Int): List<String> = filterLists[index]
}

