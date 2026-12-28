package com.wind.taiyi.verticles.sharding

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * 跨节点投递链路计数器与指标绑定测试。
 */
class DistributionStatsTest {

    @Test
    fun `should expose distribution stage counters as micrometer metrics`() {
        val registry = SimpleMeterRegistry()
        DistributionStats.bindTo(registry)

        DistributionStats.recordPublishReceived()
        DistributionStats.recordDistributeEntered()
        DistributionStats.recordShardDispatch()
        DistributionStats.recordSend("node-b")
        DistributionStats.recordRouteReceived()
        DistributionStats.recordOwnerDispatch()
        DistributionStats.recordSubscriberFound(3)
        DistributionStats.recordFinalReceived()
        DistributionStats.recordFinalDispatch()
        DistributionStats.recordLocalPublish()
        DistributionStats.recordMqttPublishDone()

        fun counter(name: String) =
            registry.get("taiyi.distribution.$name").counter().count()

        assertEquals(1.0, counter("publish.received"))
        assertEquals(1.0, counter("distribute.entered"))
        assertEquals(1.0, counter("shard.dispatch"))
        assertEquals(1.0, counter("eventbus.send"))
        assertEquals(1.0, counter("route.received"))
        assertEquals(1.0, counter("owner.dispatch"))
        assertEquals(3.0, counter("subscriber.found"))
        assertEquals(1.0, counter("final.received"))
        assertEquals(1.0, counter("final.dispatch"))
        assertEquals(1.0, counter("local.publish"))
        assertEquals(1.0, counter("mqtt.publish.done"))
    }

    @Test
    fun `should track per target send counts`() {
        DistributionStats.recordSend("node-x")
        DistributionStats.recordSend("node-x")
        DistributionStats.recordSend("node-y")

        val snapshot = DistributionStats.snapshot()
        assertTrue(snapshot.contains("node-x"), "快照应包含按目标节点的发送统计: $snapshot")
        assertTrue(snapshot.contains("node-y"), "快照应包含按目标节点的发送统计: $snapshot")
    }
}
