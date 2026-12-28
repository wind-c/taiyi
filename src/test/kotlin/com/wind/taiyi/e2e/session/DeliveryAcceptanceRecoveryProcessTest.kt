package com.wind.taiyi.e2e.session

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.util.UUID
import java.util.concurrent.TimeUnit

@Tag("cluster-e2e")
class DeliveryAcceptanceRecoveryProcessTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest(name = "durable target acceptance recovery at {0}")
    @EnumSource(DeliveryAcceptanceTestNode.KillPoint::class)
    fun `target progress and outbound recover atomically without readmitting an acknowledged target`(
        point: DeliveryAcceptanceTestNode.KillPoint
    ) = runRecovery(point)

    @ParameterizedTest(name = "outbound byte admission recovery at {0}")
    @EnumSource(DeliveryAcceptanceTestNode.KillPoint::class)
    fun `outbound byte admission recovers with target acceptance and releases capacity only after ACK`(
        point: DeliveryAcceptanceTestNode.KillPoint
    ) = runRecovery(point, budgeted = true)

    private fun runRecovery(
        point: DeliveryAcceptanceTestNode.KillPoint,
        budgeted: Boolean = false
    ) = SessionProcessTestSupport.withOwnedProcesses { nodes ->
        val nonce = UUID.randomUUID().toString()
        val extraArguments = if (budgeted) listOf("outbound-budget") else emptyList()
        val writer = SessionProcessTestSupport.launch(directory, DeliveryAcceptanceTestNode::class.java,
            "write", point.name, nonce, nodes, extraArguments)
        val marker = SessionProcessTestSupport.awaitMarker(writer, directory)
        assertEquals(nonce, marker.getString("nonce"))
        assertEquals(point.name, marker.getString("point"))
        assertEquals(writer.pid(), marker.getLong("pid"))
        assertTrue(marker.getBoolean("checkpointsDisabled"))
        assertTrue(writer.isAlive, "The writer must still hold target B's native commit boundary")
        val provenance = JsonObject(Files.readString(directory.resolve("delivery.json")))
        assertEquals(provenance, marker.getJsonObject("receipt"))
        assertEquals(DeliveryAcceptanceTestNode.TARGET_A_ID, provenance.getJsonObject("targetA").getString("clientId"))
        assertEquals(DeliveryAcceptanceTestNode.TARGET_B_ID, provenance.getJsonObject("targetB").getString("clientId"))
        writer.destroyForcibly()
        assertTrue(writer.waitFor(15, TimeUnit.SECONDS), "Killed delivery acceptance writer did not exit")
        assertFalse(writer.isAlive)

        val recovery = SessionProcessTestSupport.launch(directory, DeliveryAcceptanceTestNode::class.java,
            "recover", point.name, nonce, nodes, extraArguments)
        assertTrue(recovery.waitFor(90, TimeUnit.SECONDS)) {
            "Delivery acceptance recovery JVM did not exit: ${SessionProcessTestSupport.logTail(directory, "recover")}"
        }
        assertEquals(0, recovery.exitValue()) { SessionProcessTestSupport.logTail(directory, "recover") }
        val report = JsonObject(Files.readString(directory.resolve("recovered.json")))
        assertEquals(nonce, report.getString("nonce"))
        assertEquals(point.name, report.getString("point"))
        assertEquals(recovery.pid(), report.getLong("pid"))
        assertNotEquals(writer.pid(), recovery.pid())
        assertEquals("LOG_ONLY", report.getString("walMode"))
        assertEquals(point.committed, report.getBoolean("committed"))
        assertEquals(provenance.getString("publicationId"), report.getString("publicationId"))
        assertTrue(report.getInteger("attempt") > provenance.getInteger("attempt"))
        assertEquals(if (point.committed) JsonArray() else JsonArray(listOf(provenance.getJsonObject("targetB"))),
            report.getJsonArray("pending"), "The recovery must use the frozen target rather than its changed subscription")
        assertEquals(if (point.committed) JsonArray(listOf(DeliveryAcceptanceTestNode.TARGET_B_PACKET_ID)) else JsonArray(),
            report.getJsonArray("initialBPacketIds"))
        assertEquals(0, report.getInteger("targetAOutboundCount"))
        assertEquals(DeliveryAcceptanceTestNode.TARGET_B_PACKET_ID, report.getInteger("targetBPacketId"))
        val identity = report.getJsonObject("targetBIdentity")
        assertEquals(provenance.getString("publicationId"), identity.getString("publicationId"))
        assertEquals(DeliveryAcceptanceTestNode.TARGET_B_ID, identity.getString("targetClientId"))
        assertEquals(provenance.getJsonObject("targetB").getString("sessionId"), identity.getString("targetSessionId"))
        val currentOwner = report.getJsonObject("targetBOwner")
        val oldOwner = provenance.getJsonObject("targetBOwner")
        assertEquals(oldOwner.getString("sessionId"), currentOwner.getString("sessionId"))
        assertTrue(currentOwner.getLong("epoch") > oldOwner.getLong("epoch"))
        assertNotEquals(oldOwner.getString("nodeBootId"), currentOwner.getString("nodeBootId"))
        assertTrue(report.getBoolean("completionPreservedOutbound"))
        assertTrue(report.getBoolean("targetSlotsReused"))
        if (budgeted) {
            assertEquals(1024L, provenance.getLong("maxOutboundBytesPerSession"))
            val budget = report.getJsonObject("outboundBudget")
            assertEquals(1024L, budget.getLong("maxOutboundBytesPerSession"))
            val accepted = budget.getJsonArray("acceptedBeforeRefusal")
            assertEquals(1, accepted.size())
            val acceptedMessage = accepted.getJsonObject(0)
            assertEquals(DeliveryAcceptanceTestNode.TARGET_B_PACKET_ID, acceptedMessage.getInteger("packetId"))
            assertEquals(1, acceptedMessage.getInteger("qos"))
            assertEquals("WAITING_FOR_PUBACK", acceptedMessage.getString("status"))
            assertEquals("delivery/process/value", acceptedMessage.getString("topic"))
            assertEquals("delivery/process/value", acceptedMessage.getString("actualTopic"))
            assertEquals("delivery-$nonce", acceptedMessage.getString("payload"))
            assertEquals(JsonArray(listOf(JsonObject().put("id", 0x0B).put("val", 23))),
                acceptedMessage.getJsonArray("properties"))
            assertEquals(identity, acceptedMessage.getJsonObject("deliveryIdentity"))
            assertEquals(if (point.committed) accepted else JsonArray(), budget.getJsonArray("beforeReconnect"))
            assertEquals(401, budget.getInteger("refusedPacketId"))
            assertEquals(958, budget.getInteger("refusedPayloadBytes"))
            assertEquals("SessionOutboundCapacityExceededException", budget.getString("refusalType"))
            assertEquals(accepted, budget.getJsonArray("afterRefusal"))
            assertEquals("ALREADY_ACCEPTED", budget.getString("duplicateResult"))
            assertEquals(accepted, budget.getJsonArray("afterDuplicate"))
            assertEquals(JsonArray(), budget.getJsonArray("afterAcceptedACK"))
            val recoveryTime = provenance.getLong("leaseUntilMillis") + 1
            val fullBudget = JsonArray(listOf(JsonObject().put("packetId", 401).put("qos", 1)
                .put("status", "WAITING_FOR_PUBACK").put("topic", "a").put("actualTopic", "a")
                .put("payload", "A".repeat(958)).put("properties", null).put("deliveryIdentity", null)
                .put("createdAt", recoveryTime).put("lastSendAt", recoveryTime).put("retryCount", 0)
                .put("expiresAtMillis", null)))
            assertEquals(fullBudget, budget.getJsonArray("fullBudgetRecords"),
                "The target ACK must release its entire recovered charge for a literal 1024-byte record")
            assertEquals(402, budget.getInteger("extraPacketId"))
            assertEquals(0, budget.getInteger("extraPayloadBytes"))
            assertEquals("SessionOutboundCapacityExceededException", budget.getString("extraRefusalType"))
            assertEquals(fullBudget, budget.getJsonArray("afterFullBudgetRefusal"))
            assertEquals(JsonArray(), budget.getJsonArray("finalRecords"))
        }
        // Preserve only small verification records before JUnit removes its temporary native work.
        val evidenceDirectory = Path.of(".scratch", if (budgeted) "05-outbound-process" else "05-delivery-process", nonce).toAbsolutePath()
        Files.createDirectories(evidenceDirectory)
        val evidenceNames = listOf("delivery.json", "kill-marker.json", "recovered.json", "write.log", "recover.log") +
            if (budgeted) listOf("write.args", "recover.args") else emptyList()
        for (name in evidenceNames) {
            Files.copy(directory.resolve(name), evidenceDirectory.resolve(name), StandardCopyOption.REPLACE_EXISTING)
        }
    }
}
