package com.wind.taiyi.e2e.session

import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.ignite.IgniteOwnedSessionStorage
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean

/** Native PUBREC transaction boundaries; LOG_ONLY process death does not simulate host power loss. */
object OutboundOrderTestNode {
    enum class KillPoint { BEFORE_COMMIT, AFTER_COMMIT_BEFORE_RETURN }

    private const val CLIENT_ID = "outbound-order-process-client"
    private const val NODE_ID = "outbound-order-process-node"
    private const val TOPIC = "outbound/order/process"
    private const val CREATED_AT = 1_700_000_000_000L

    @JvmStatic
    fun main(args: Array<String>) {
        require(args.size == 6) { "Expected mode, kill point, directory, nonce and two ports" }
        val mode = args[0]
        require(mode == "write" || mode == "recover")
        val point = KillPoint.valueOf(args[1])
        val directory = Path.of(args[2])
        val nonce = args[3]
        val configuration = SessionProcessTestSupport.configuration(directory.resolve("ignite-work"),
            args[4].toInt(), args[5].toInt(), NODE_ID)
        val result = Ignition.start(configuration).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            if (mode == "write") write(ignite, directory, nonce, point)
            recover(ignite, directory, nonce, point)
                .put("pid", ProcessHandle.current().pid()).put("nonce", nonce).put("point", point.name)
                .put("walMode", configuration.dataStorageConfiguration.walMode.name)
        }
        SessionProcessTestSupport.publish(directory.resolve("recovered.json"), result)
    }

    private fun write(ignite: Ignite, directory: Path, nonce: String, point: KillPoint): Nothing {
        val store = storage(ignite)
        SessionProcessTestSupport.disableCheckpoints(ignite)
        val owner = store.activate(store.beginConnect(request(ignite, "write-$nonce"))).owner
        val second = publication(2, nonce)
        val first = publication(1, nonce)
        store.saveInflight(owner, InflightDirection.OUTBOUND, second)
        store.saveInflight(owner, InflightDirection.OUTBOUND, first)
        store.saveInflight(owner, InflightDirection.OUTBOUND,
            first.copy(status = InflightStatus.WAITING_FOR_PUBCOMP))
        check(store.snapshot(owner).outbound.map { it.messageId } == listOf(2, 1))
        val provenance = JsonObject().put("owner", SessionOwnerJson.encode(owner)).put("createdAt", CREATED_AT)
        SessionProcessTestSupport.publish(directory.resolve("order.json"), provenance)

        // Initialization also commits. Arm only after the second wrapper has opened its caches.
        val armed = AtomicBoolean(false)
        val gate = {
            if (armed.get()) SessionProcessTestSupport.awaitKill(directory, point.name, nonce, provenance)
        }
        val instrumented = when (point) {
            KillPoint.BEFORE_COMMIT -> SessionProcessTestSupport.atCommit(ignite, before = gate)
            KillPoint.AFTER_COMMIT_BEFORE_RETURN -> SessionProcessTestSupport.atCommit(ignite, after = gate)
        }
        val gatedStore = storage(instrumented)
        armed.set(true)
        gatedStore.saveInflight(owner, InflightDirection.OUTBOUND,
            second.copy(status = InflightStatus.WAITING_FOR_PUBCOMP))
        error("The parent must terminate the writer while the native PUBREC commit gate is held")
    }

    private fun recover(ignite: Ignite, directory: Path, nonce: String, point: KillPoint): JsonObject {
        val provenance = JsonObject(Files.readString(directory.resolve("order.json")))
        val previous = SessionOwnerJson.decode(provenance.getJsonObject("owner"))
        val store = storage(ignite)
        val expected = when (point) {
            KillPoint.BEFORE_COMMIT -> listOf(2, 1)
            KillPoint.AFTER_COMMIT_BEFORE_RETURN -> listOf(1, 2)
        }
        // Inspect the committed predecessor before owner-failure compensation changes the header.
        val initial = store.snapshot(previous).outbound
        check(initial.map { it.messageId } == expected) { "WAL restored an incorrect outbound order at $point" }
        initial.forEach { message ->
            verifyPublication(message, nonce)
            val status = if (point == KillPoint.BEFORE_COMMIT && message.messageId == 2)
                InflightStatus.WAITING_FOR_PUBREC else InflightStatus.WAITING_FOR_PUBCOMP
            check(message.status == status && message.retryCount == 0)
        }
        check(store.compensateOwnerFailure(previous, System.currentTimeMillis()))
        val connected = store.activate(store.beginConnect(request(ignite, "recover-$nonce")))
        val owner = connected.owner
        check(connected.sessionPresent && owner.sessionId == previous.sessionId)
        check(owner.epoch > previous.epoch && owner.nodeBootId != previous.nodeBootId)
        val restoredIds = connected.snapshot.outbound.map { it.messageId }
        check(restoredIds == expected) { "Owner replacement changed the recovered order" }

        // Retry updates are deliberately written in reverse order with unrelated send times.
        initial.asReversed().forEachIndexed { index, message ->
            store.saveInflight(owner, InflightDirection.OUTBOUND,
                message.copy(retryCount = 1, lastSendAt = CREATED_AT + 200 - index * 100))
        }
        val retryIds = store.snapshot(owner).outbound.map { it.messageId }
        check(retryIds == expected) { "Retry timestamps changed the persistent exchange order" }
        if (point == KillPoint.BEFORE_COMMIT) {
            val second = requireNotNull(store.getInflight(owner, InflightDirection.OUTBOUND, 2))
            store.saveInflight(owner, InflightDirection.OUTBOUND,
                second.copy(status = InflightStatus.WAITING_FOR_PUBCOMP))
        }
        val releasedIds = store.snapshot(owner).outbound.map { it.messageId }
        check(releasedIds == listOf(1, 2))
        val duplicateIds = mutableListOf<List<Int>>()
        for (id in listOf(1, 2)) {
            val released = requireNotNull(store.getInflight(owner, InflightDirection.OUTBOUND, id))
            store.saveInflight(owner, InflightDirection.OUTBOUND,
                released.copy(retryCount = 2, lastSendAt = CREATED_AT + 1_000 - id * 100))
            val ids = store.snapshot(owner).outbound.map { it.messageId }
            check(ids == listOf(1, 2)) { "A repeated PUBREC moved packet $id" }
            duplicateIds.add(ids)
        }
        val final = store.snapshot(owner).outbound
        final.forEach { message ->
            verifyPublication(message, nonce)
            check(message.status == InflightStatus.WAITING_FOR_PUBCOMP && message.retryCount == 2)
        }
        return JsonObject().put("initial", JsonArray(initial.map(::messageJson)))
            .put("owner", SessionOwnerJson.encode(owner)).put("sessionPresent", connected.sessionPresent)
            .put("restoredPacketIds", JsonArray(restoredIds)).put("retryPacketIds", JsonArray(retryIds))
            .put("releasedPacketIds", JsonArray(releasedIds))
            .put("duplicatePacketIds", JsonArray(duplicateIds.map(::JsonArray)))
            .put("final", JsonArray(final.map(::messageJson)))
    }

    private fun request(ignite: Ignite, connection: String) = SessionConnectRequest(
        CLIENT_ID, NODE_ID, ignite.cluster().localNode().id(), connection, 5, false, 0xFFFFFFFFL)

    private fun storage(ignite: Ignite) = CacheConfigurations.fromJson(JsonObject()).ownedSessions.let { config ->
        IgniteOwnedSessionStorage(ignite, config.headers, config.subscriptions, config.inflight, config.cleanup,
            config.publications)
    }

    private fun publication(id: Int, nonce: String) = InflightMessage(
        id, MqttPublishMessage.create(id, MqttQoS.EXACTLY_ONCE, false, false, TOPIC,
            Buffer.buffer(payload(nonce, id)), MqttProperties()), MqttQoS.EXACTLY_ONCE, TOPIC,
        status = InflightStatus.WAITING_FOR_PUBREC, createdAt = CREATED_AT, lastSendAt = CREATED_AT + id)

    private fun payload(nonce: String, id: Int) = "order-$nonce-$id"

    private fun verifyPublication(message: InflightMessage, nonce: String) {
        check(message.messageId in 1..2 && message.createdAt == CREATED_AT)
        check(message.actualTopic == TOPIC && message.effectiveQos == MqttQoS.EXACTLY_ONCE)
        check(message.message.topicName() == TOPIC && message.message.qosLevel() == MqttQoS.EXACTLY_ONCE)
        check(message.message.payload().toString(Charsets.UTF_8) == payload(nonce, message.messageId))
    }

    private fun messageJson(message: InflightMessage) = JsonObject().put("packetId", message.messageId)
        .put("payload", message.message.payload().toString(Charsets.UTF_8)).put("createdAt", message.createdAt)
        .put("status", message.status.name).put("qos", message.effectiveQos.value())
        .put("retryCount", message.retryCount).put("lastSendAt", message.lastSendAt)
}
