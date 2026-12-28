package com.wind.taiyi.e2e.session

import com.wind.taiyi.codec.DurablePublicationJson
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.RetainedMessage
import com.wind.taiyi.storage.RetainedMessageStorage
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.ignite.IgniteOwnedSessionStorage
import com.wind.taiyi.storage.ignite.IgniteRetainedMessageStorage
import com.wind.taiyi.support.collectRetainedPages
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import java.nio.file.Files
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.atomic.AtomicBoolean

/** Real retained/work commit gates followed by public retained queries in a fresh JVM. */
object RetainedPublicationTestNode {
    enum class KillPoint(val deleting: Boolean, val committed: Boolean) {
        UPSERT_BEFORE_COMMIT(false, false),
        UPSERT_AFTER_COMMIT_BEFORE_RETURN(false, true),
        DELETE_BEFORE_COMMIT(true, false),
        DELETE_AFTER_COMMIT_BEFORE_RETURN(true, true);

        val mode: String get() = if (deleting) "DELETE" else "UPSERT"
    }

    const val TOPIC = "retained/process/value"
    const val SENTINEL_TOPIC = "retained/process/sentinel"
    const val PATTERN = "retained/process/+"
    const val EXPIRY_INTERVAL_SECONDS = 300
    private const val NODE_ID = "retained-publication-process"
    private const val SOURCE_ID = "retained-process-source"
    private const val LEASE_MILLIS = 10_000L

    @JvmStatic
    fun main(args: Array<String>) {
        require(args.size == 6) { "Expected mode, kill point, directory, nonce and two ports" }
        val processMode = args[0]
        require(processMode == "write" || processMode == "recover")
        val point = KillPoint.valueOf(args[1])
        val directory = Path.of(args[2])
        val nonce = args[3]
        val configuration = SessionProcessTestSupport.configuration(directory.resolve("ignite-work"),
            args[4].toInt(), args[5].toInt(), NODE_ID)
        val report = Ignition.start(configuration).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            if (processMode == "write") write(ignite, directory, nonce, point)
            recover(ignite, directory, nonce, point)
                .put("pid", ProcessHandle.current().pid()).put("nonce", nonce)
                .put("mode", point.mode).put("processMode", processMode).put("point", point.name)
                .put("walMode", configuration.dataStorageConfiguration.walMode.name)
        }
        // Successful recovery includes closing the physical node and its native resources.
        SessionProcessTestSupport.publish(directory.resolve("recovered.json"), report)
    }

    private fun write(ignite: Ignite, directory: Path, nonce: String, point: KillPoint): Nothing {
        val now = System.currentTimeMillis()
        val clock = fixedClock(now)
        val store = storage(ignite, clock)
        val retained = retainedStorage(ignite, clock)
        SessionProcessTestSupport.disableCheckpoints(ignite)
        saveOrdinary(retained, TOPIC, "OLD-$nonce")
        saveOrdinary(retained, SENTINEL_TOPIC, "SENTINEL-$nonce")
        val owner = store.activate(store.beginConnect(SessionConnectRequest(
            SOURCE_ID, NODE_ID, ignite.cluster().localNode().id(), "write-$nonce", 5, false, 0xFFFFFFFFL))).owner
        val message = MqttPublishMessage.create(42, MqttQoS.EXACTLY_ONCE, false, true, TOPIC,
            Buffer.buffer(if (point.deleting) "" else "A-$nonce"), MqttProperties().apply {
                add(MqttProperties.IntegerProperty(0x02, EXPIRY_INTERVAL_SECONDS))
            })
        // Receipt and first-dispatch times deliberately differ: retries must preserve the receipt deadline.
        val receivedAt = now - 5_000
        val receipt = store.receiveInboundQos2(owner, 42, JsonPublishMessage.from(message),
            PublicationExtensions.EMPTY, receivedAtMillis = receivedAt)
        val released = requireNotNull(store.releaseInboundQos2(owner, 42, receipt.exchangeId))
        val original = claim(store, now)
        check(original.publicationId == released.publicationId)
        check(original.expiryStartedAtMillis == receivedAt && original.firstPublishedAtMillis == now)
        val provenance = JsonObject().put("mode", point.mode).put("point", point.name).put("nonce", nonce)
            .put("original", DurablePublicationJson.encode(original))
            .put("expectedDeadlineMillis", receivedAt + 300_000L)
            .put("beforeApply", observe(retained, "OLD-$nonce", 1, null, nonce))
        SessionProcessTestSupport.publish(directory.resolve("retained.json"), provenance)

        // Cache/control initialization also commits; arm only after both wrappers have opened their caches.
        val armed = AtomicBoolean(false)
        val gate = {
            if (armed.get()) SessionProcessTestSupport.awaitKill(directory, point.name, nonce, provenance)
        }
        val instrumented = if (point.committed) SessionProcessTestSupport.atCommit(ignite, after = gate)
        else SessionProcessTestSupport.atCommit(ignite, before = gate)
        val gatedStore = storage(instrumented, clock)
        armed.set(true)
        gatedStore.applyRetainedPublication(original)
        error("The parent must terminate the writer at the retained publication transaction boundary")
    }

    private fun recover(ignite: Ignite, directory: Path, nonce: String, point: KillPoint): JsonObject {
        val provenance = JsonObject(Files.readString(directory.resolve("retained.json")))
        check(provenance.getString("nonce") == nonce && provenance.getString("point") == point.name)
        val original = DurablePublicationJson.decode(requireNotNull(provenance.getJsonObject("original")))
        val now = original.leaseUntilMillis + 1
        val clock = fixedClock(now)
        val store = storage(ignite, clock)
        val retained = retainedStorage(ignite, clock)
        val deadline = requireNotNull(provenance.getLong("expectedDeadlineMillis"))
        check(deadline == original.expiryStartedAtMillis + 300_000L && deadline > now)
        val initialPayload = if (point.committed) {
            if (point.deleting) null else "A-$nonce"
        } else "OLD-$nonce"
        val preRetry = observe(retained, initialPayload,
            if (point.committed && !point.deleting) 2 else 1,
            if (point.committed && !point.deleting) deadline else null, nonce)
        val reclaimed = claim(store, now)
        check(reclaimed.publicationId == original.publicationId)
        check(reclaimed.claimId != original.claimId && reclaimed.attempt > original.attempt)
        check(reclaimed.sourceOwner == original.sourceOwner && reclaimed.source == original.source)
        check(reclaimed.expiryStartedAtMillis == original.expiryStartedAtMillis)
        check(reclaimed.firstPublishedAtMillis == original.firstPublishedAtMillis)

        // A newer retained value makes replay observable even when A's payload and deadline are unchanged.
        saveOrdinary(retained, TOPIC, "B-$nonce")
        check(!store.applyRetainedPublication(original)) { "An expired source claim must not mutate newer retained data" }
        val beforeRetry = observe(retained, "B-$nonce", 1, null, nonce)
        check(store.applyRetainedPublication(reclaimed))
        val retryPayload = if (point.committed) "B-$nonce" else if (point.deleting) null else "A-$nonce"
        val afterRetry = observe(retained, retryPayload,
            if (!point.committed && !point.deleting) 2 else 1,
            if (!point.committed && !point.deleting) deadline else null, nonce)

        saveOrdinary(retained, TOPIC, "C-$nonce")
        check(store.applyRetainedPublication(reclaimed))
        val afterRepeat = observe(retained, "C-$nonce", 1, null, nonce)
        check(store.preparePublicationDeliveries(reclaimed, emptyList()) == emptyList<PublicationDeliveryTarget>())
        check(store.completePublication(reclaimed, now))
        check(!store.applyRetainedPublication(original))
        check(!store.applyRetainedPublication(reclaimed))
        val afterCompletion = observe(retained, "C-$nonce", 1, null, nonce)
        check(store.openMaintenance().use { it.claimDuePublications(now, 1_000, 8, LEASE_MILLIS).items.isEmpty() })
        return JsonObject().put("committed", point.committed)
            .put("original", DurablePublicationJson.encode(original))
            .put("reclaimed", DurablePublicationJson.encode(reclaimed))
            .put("expectedDeadlineMillis", deadline).put("recoveryTimeMillis", now)
            .put("preRetry", preRetry).put("beforeRetry", beforeRetry).put("afterRetry", afterRetry)
            .put("afterRepeat", afterRepeat).put("afterCompletion", afterCompletion)
    }

    private fun claim(store: OwnedSessionStorage, now: Long) = store.openMaintenance().use {
        it.claimDuePublications(now, 1_000, 8, LEASE_MILLIS).items.single()
    }

    private fun storage(ignite: Ignite, clock: Clock): OwnedSessionStorage =
        CacheConfigurations.fromJson(JsonObject()).ownedSessions.let { config ->
            IgniteOwnedSessionStorage(ignite, config.headers, config.subscriptions, config.inflight, config.cleanup,
                config.publications, clock, receiptConfig = config.receipts)
        }

    private fun retainedStorage(ignite: Ignite, clock: Clock): RetainedMessageStorage =
        IgniteRetainedMessageStorage(ignite, CacheConfigurations.fromJson(JsonObject()).retainedMessages, clock)

    private fun saveOrdinary(retained: RetainedMessageStorage, topic: String, payload: String) {
        retained.saveRetainedMessage(topic, MqttPublishMessage.create(0, MqttQoS.AT_LEAST_ONCE, false, true,
            topic, Buffer.buffer(payload), MqttProperties()))
    }

    private fun observe(retained: RetainedMessageStorage, payload: String?, qos: Int, deadline: Long?,
        nonce: String): JsonObject {
        val exact = retained.getRetainedMessage(TOPIC)?.let(::messageJson)
        val wildcard = JsonObject(retained.collectRetainedPages(PATTERN).mapValues { messageJson(it.value) })
        val sentinel = retained.getRetainedMessage(SENTINEL_TOPIC)?.let(::messageJson)
        val expected = payload?.let { expectedMessage(TOPIC, it, qos, deadline) }
        val expectedSentinel = expectedMessage(SENTINEL_TOPIC, "SENTINEL-$nonce", 1, null)
        check(exact == expected) { "Unexpected exact retained state: expected=$expected actual=$exact" }
        check(sentinel == expectedSentinel) { "The independent retained sentinel changed" }
        check(wildcard.fieldNames() == if (expected == null) setOf(SENTINEL_TOPIC) else setOf(TOPIC, SENTINEL_TOPIC))
        check(wildcard.getJsonObject(TOPIC) == expected)
        check(wildcard.getJsonObject(SENTINEL_TOPIC) == expectedSentinel)
        return JsonObject().put("exact", exact).put("wildcard", wildcard).put("sentinelExact", sentinel)
    }

    private fun messageJson(retained: RetainedMessage) = JsonObject()
        .put("topic", retained.message.topicName()).put("payload", retained.message.payload().toString(Charsets.UTF_8))
        .put("qos", retained.message.qosLevel().value()).put("retain", retained.message.isRetain)
        .put("expiresAtMillis", retained.expiresAtMillis)

    private fun expectedMessage(topic: String, payload: String, qos: Int, deadline: Long?) = JsonObject()
        .put("topic", topic).put("payload", payload).put("qos", qos).put("retain", true)
        .put("expiresAtMillis", deadline)

    private fun fixedClock(millis: Long) = Clock.fixed(Instant.ofEpochMilli(millis), ZoneOffset.UTC)
}
