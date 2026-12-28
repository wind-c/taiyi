package com.wind.taiyi.e2e.session

import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.storage.RetainedMaintenanceResult
import com.wind.taiyi.storage.RetainedMessage
import com.wind.taiyi.storage.RetainedMessageStorage
import com.wind.taiyi.storage.ignite.IgniteRetainedMessageStorage
import com.wind.taiyi.support.collectRetainedPages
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
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset

/** A completed bounded expiry sweep, then forced process death and public WAL recovery reads. */
object RetainedCleanupTestNode {
    const val POINT = "AFTER_CLEANUP"
    const val EXPIRED_A = "cleanup/process/expired-a"
    const val EXPIRED_B = "cleanup/process/expired-b"
    const val SENTINEL = "cleanup/process/sentinel"
    const val FUTURE = "cleanup/process/future"
    const val PATTERN = "cleanup/process/+"
    private const val NODE_ID = "retained-cleanup-process"

    @JvmStatic
    fun main(args: Array<String>) {
        require(args.size == 6) { "Expected mode, point, directory, nonce and two ports" }
        val mode = args[0]
        require(mode == "write" || mode == "recover")
        require(args[1] == POINT)
        val directory = Path.of(args[2])
        val nonce = args[3]
        val configuration = SessionProcessTestSupport.configuration(directory.resolve("ignite-work"),
            args[4].toInt(), args[5].toInt(), NODE_ID)
        val report = Ignition.start(configuration).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            if (mode == "write") write(ignite, directory, nonce)
            recover(ignite, directory, nonce)
                .put("pid", ProcessHandle.current().pid()).put("nonce", nonce)
                .put("processMode", mode).put("point", POINT)
                .put("walMode", configuration.dataStorageConfiguration.walMode.name)
        }
        // Recovery succeeds only after its physical node and maintenance resources have closed.
        SessionProcessTestSupport.publish(directory.resolve("recovered.json"), report)
    }

    private fun write(ignite: Ignite, directory: Path, nonce: String): Nothing {
        val baseTime = System.currentTimeMillis()
        val initial = storage(ignite, baseTime)
        SessionProcessTestSupport.disableCheckpoints(ignite)
        save(initial, EXPIRED_A, "OLD-A-$nonce", 1)
        save(initial, EXPIRED_B, "OLD-B-$nonce", 1)
        save(initial, SENTINEL, "SENTINEL-$nonce")
        save(initial, FUTURE, "FUTURE-$nonce", 3_600)
        val sweepTime = baseTime + 2_000L
        val retained = storage(ignite, sweepTime)
        retained.openMaintenance().use { maintenance ->
            val steps = JsonArray()
            var removed = 0
            repeat(4) { index ->
                val result = maintenance.step(1)
                check(result.scanned == 1 && result.failedRecords == 0)
                check(result.scanIncomplete == (index < 3))
                removed += result.removed
                steps.add(stepJson(result))
            }
            check(removed == 2)
            // These removals do not run lazy expiry reads: false proves cleanup already deleted both keys.
            val expiredRemovalResults = expiredRemovalResults(retained)
            val provenance = JsonObject().put("pid", ProcessHandle.current().pid()).put("nonce", nonce)
                .put("processMode", "write").put("point", POINT)
                .put("baseTimeMillis", baseTime).put("sweepTimeMillis", sweepTime)
                .put("futureDeadlineMillis", baseTime + 3_600_000L)
                .put("steps", steps).put("expiredRemovalResults", expiredRemovalResults)
                .put("afterCleanup", observe(retained, nonce, baseTime, replacement = false))
            SessionProcessTestSupport.publish(directory.resolve("cleanup.json"), provenance)
            // No extra WAL flush: the parent kills after the production cleanup calls returned.
            SessionProcessTestSupport.awaitKill(directory, POINT, nonce, provenance)
        }
    }

    private fun recover(ignite: Ignite, directory: Path, nonce: String): JsonObject {
        val provenance = JsonObject(Files.readString(directory.resolve("cleanup.json")))
        check(provenance.getString("nonce") == nonce && provenance.getString("point") == POINT)
        val baseTime = requireNotNull(provenance.getLong("baseTimeMillis"))
        val sweepTime = requireNotNull(provenance.getLong("sweepTimeMillis"))
        check(sweepTime == baseTime + 2_000L)
        check(provenance.getLong("futureDeadlineMillis") == baseTime + 3_600_000L)
        val retained = storage(ignite, sweepTime)
        // Observe persisted absence before any exact or wildcard read can lazily remove old data.
        val expiredRemovalResults = expiredRemovalResults(retained)
        val afterRecovery = observe(retained, nonce, baseTime, replacement = false)
        save(retained, EXPIRED_A, "REPLACEMENT-$nonce")
        val steps = retained.openMaintenance().use { maintenance ->
            JsonArray().also { results ->
                repeat(3) { index ->
                    val result = maintenance.step(1)
                    check(result.scanned == 1 && result.removed == 0 && result.failedRecords == 0)
                    check(result.scanIncomplete == (index < 2))
                    results.add(stepJson(result))
                }
            }
        }
        val afterReplacement = observe(retained, nonce, baseTime, replacement = true)
        check(!retained.removeRetainedMessage(EXPIRED_B))
        return JsonObject().put("provenance", provenance)
            .put("baseTimeMillis", baseTime).put("sweepTimeMillis", sweepTime)
            .put("futureDeadlineMillis", baseTime + 3_600_000L)
            .put("expiredRemovalResults", expiredRemovalResults).put("afterRecovery", afterRecovery)
            .put("replacementSteps", steps).put("afterReplacement", afterReplacement)
    }

    private fun expiredRemovalResults(retained: RetainedMessageStorage) = JsonObject().also { result ->
        for (topic in listOf(EXPIRED_A, EXPIRED_B)) {
            val removed = retained.removeRetainedMessage(topic)
            check(!removed) { "Expired retained data survived the completed physical sweep: $topic" }
            result.put(topic, removed)
        }
    }

    private fun observe(retained: RetainedMessageStorage, nonce: String, baseTime: Long,
        replacement: Boolean): JsonObject {
        val expected = JsonObject()
            .put(SENTINEL, expectedMessage(SENTINEL, "SENTINEL-$nonce", null, null))
            .put(FUTURE, expectedMessage(FUTURE, "FUTURE-$nonce", baseTime + 3_600_000L, 3_598L))
        if (replacement) expected.put(EXPIRED_A, expectedMessage(EXPIRED_A, "REPLACEMENT-$nonce", null, null))
        val exact = JsonObject(expected.fieldNames().associateWith { topic ->
            retained.getRetainedMessage(topic)?.let(::messageJson)
        })
        val wildcard = JsonObject(retained.collectRetainedPages(PATTERN).mapValues { messageJson(it.value) })
        check(exact == expected) { "Unexpected exact retained state: expected=$expected actual=$exact" }
        check(wildcard == expected) { "Unexpected wildcard retained state: expected=$expected actual=$wildcard" }
        return JsonObject().put("exact", exact).put("wildcard", wildcard)
    }

    private fun storage(ignite: Ignite, nowMillis: Long): RetainedMessageStorage =
        IgniteRetainedMessageStorage(ignite, CacheConfigurations.fromJson(JsonObject()).retainedMessages,
            Clock.fixed(Instant.ofEpochMilli(nowMillis), ZoneOffset.UTC))

    private fun save(retained: RetainedMessageStorage, topic: String, payload: String, expiry: Int? = null) {
        retained.saveRetainedMessage(topic, MqttPublishMessage.create(0, MqttQoS.AT_LEAST_ONCE, false, true,
            topic, Buffer.buffer(payload), MqttProperties().apply {
                expiry?.let { add(MqttProperties.IntegerProperty(0x02, it)) }
            }))
    }

    private fun stepJson(result: RetainedMaintenanceResult) = JsonObject()
        .put("scanned", result.scanned).put("removed", result.removed)
        .put("failedRecords", result.failedRecords).put("scanIncomplete", result.scanIncomplete)

    private fun messageJson(retained: RetainedMessage) = JsonObject()
        .put("topic", retained.message.topicName()).put("payload", retained.message.payload().toString(Charsets.UTF_8))
        .put("qos", retained.message.qosLevel().value()).put("retain", retained.message.isRetain)
        .put("expiresAtMillis", retained.expiresAtMillis).put("expiryIntervalSeconds",
            (retained.message.properties().getProperty(0x02) as? MqttProperties.IntegerProperty)
                ?.let { Integer.toUnsignedLong(it.value()) })

    private fun expectedMessage(topic: String, payload: String, deadline: Long?, remainingSeconds: Long?) = JsonObject()
        .put("topic", topic).put("payload", payload).put("qos", 1).put("retain", true)
        .put("expiresAtMillis", deadline).put("expiryIntervalSeconds", remainingSeconds)
}
