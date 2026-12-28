package com.wind.taiyi.verticles.sharding

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/**
 * 跨节点投递链路分级计数器。
 *
 * 用于定位消息在跨节点分发链路的哪一级丢失，并作为 Micrometer 指标暴露：
 *   1. publishReceived  —— MQTT 接入层收到 PUBLISH
 *   2. distributeEntered—— 进入分发逻辑
 *   3. shardDispatch    —— 进入分片路由
 *   4. eventBusSend     —— 向 owner 节点发出 EventBus 消息
 *   5. routeReceived    —— owner 节点收到路由消息
 *   6. ownerDispatch    —— owner 节点查询本地订阅树
 *   7. subscriberFound  —— 在订阅树中找到的订阅者数
 *   8. finalReceived    —— 最终节点收到
 *   9. finalDispatch    —— 准备投给本地客户端
 *  10. localPublish     —— 调用 publishMessage
 *  11. mqttPublishDone  —— 下发完成
 *
 * 指标命名规则：`taiyi.distribution.<stage>`，便于在 Grafana/Prometheus 中
 * 按 stage 聚合比对，定位丢失发生在哪一跳。
 *
 * 计数为累计值（不做 reset），以便用 Micrometer 的 FunctionCounter 直接暴露；
 * 周期性日志快照使用 [snapshot] 计算增量。
 */
object DistributionStats {

    // ==================== 各级累计计数 ====================

    val publishReceived = AtomicLong()
    val distributeEntered = AtomicLong()
    val shardDispatch = AtomicLong()
    val eventBusSend = AtomicLong()
    val routeReceived = AtomicLong()
    val ownerDispatch = AtomicLong()
    val subscriberFound = AtomicLong()
    val finalReceived = AtomicLong()
    val finalDispatch = AtomicLong()
    val localPublish = AtomicLong()
    val mqttPublishDone = AtomicLong()

    /** 按目标节点统计的 EventBus 发送数：目标节点 -> 数量 */
    val sendByTarget = ConcurrentHashMap<String, AtomicLong>()

    /** 每条消息的 targetNodeIds 数量分布：数量 -> 次数 */
    val targetCountDist = ConcurrentHashMap<Int, AtomicLong>()

    /** 路由阶段统计：目标节点 -> 次数（本地路由到自己的也算） */
    val routeTargets = ConcurrentHashMap<String, AtomicLong>()

    // ==================== 指标绑定 ====================

    private val counters = ConcurrentHashMap<String, Counter>()

    /**
     * 将各级计数绑定到 Micrometer 注册表。
     *
     * 使用 Counter 而非 FunctionCounter：Counter 的 increment 是 O(1) 原子操作，
     * 在十万级 msg/s 下开销可忽略，且语义上更直观（累计增量）。
     */
    fun bindTo(registry: MeterRegistry) {
        val stages = listOf(
            "publish.received" to publishReceived,
            "distribute.entered" to distributeEntered,
            "shard.dispatch" to shardDispatch,
            "eventbus.send" to eventBusSend,
            "route.received" to routeReceived,
            "owner.dispatch" to ownerDispatch,
            "subscriber.found" to subscriberFound,
            "final.received" to finalReceived,
            "final.dispatch" to finalDispatch,
            "local.publish" to localPublish,
            "mqtt.publish.done" to mqttPublishDone
        )
        for ((name, counter) in stages) {
            counters.computeIfAbsent(name) {
                Counter.builder("taiyi.distribution.$name")
                    .description("Cross-node distribution stage counter: $name")
                    .register(registry)
            }
        }
    }

    /** 递增某级计数并同步更新指标（热路径，O(1) 原子操作） */
    private fun AtomicLong.inc(metric: String? = null) {
        incrementAndGet()
        metric?.let { counters[it]?.increment() }
    }

    fun recordPublishReceived() = publishReceived.inc("publish.received")
    fun recordDistributeEntered() = distributeEntered.inc("distribute.entered")
    fun recordShardDispatch() = shardDispatch.inc("shard.dispatch")
    fun recordRouteReceived() = routeReceived.inc("route.received")
    fun recordOwnerDispatch() = ownerDispatch.inc("owner.dispatch")
    fun recordSubscriberFound(count: Int) {
        subscriberFound.addAndGet(count.toLong())
        counters["subscriber.found"]?.increment(count.toDouble())
    }
    fun recordFinalReceived() = finalReceived.inc("final.received")
    fun recordFinalDispatch() = finalDispatch.inc("final.dispatch")
    fun recordLocalPublish() = localPublish.inc("local.publish")
    fun recordMqttPublishDone() = mqttPublishDone.inc("mqtt.publish.done")

    fun recordSend(target: String) {
        eventBusSend.inc("eventbus.send")
        sendByTarget.computeIfAbsent(target) { AtomicLong() }.incrementAndGet()
    }

    fun recordRouteTarget(target: String) {
        routeTargets.computeIfAbsent(target) { AtomicLong() }.incrementAndGet()
    }

    fun recordTargetCount(count: Int) {
        targetCountDist.computeIfAbsent(count) { AtomicLong() }.incrementAndGet()
    }

    /**
     * 周期性日志快照：返回可读摘要（不重置累计值，指标由 Micrometer 负责暴露）。
     */
    fun snapshot(): String = buildString {
        append("publishReceived=").append(publishReceived.get())
        append(" distributeEntered=").append(distributeEntered.get())
        append(" shardDispatch=").append(shardDispatch.get())
        append(" eventBusSend=").append(eventBusSend.get())
        append(" routeReceived=").append(routeReceived.get())
        append(" ownerDispatch=").append(ownerDispatch.get())
        append(" subscriberFound=").append(subscriberFound.get())
        append(" finalReceived=").append(finalReceived.get())
        append(" finalDispatch=").append(finalDispatch.get())
        append(" localPublish=").append(localPublish.get())
        append(" mqttPublishDone=").append(mqttPublishDone.get())
        append(" | sendByTarget=").append(drain(sendByTarget))
        append(" routeTargets=").append(drain(routeTargets))
        append(" targetCountDist=").append(drain(targetCountDist))
    }

    private fun drain(map: ConcurrentHashMap<*, AtomicLong>): String {
        val snapshot = map.entries.associate { it.key.toString() to it.value.getAndSet(0) }
            .filterValues { it > 0 }
        return if (snapshot.isEmpty()) "{}" else snapshot.toString()
    }
}
