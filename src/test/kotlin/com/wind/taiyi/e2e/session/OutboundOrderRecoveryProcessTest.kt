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

/** Actual WAL rollback/commit and owner replacement; TCP ordering is covered by the protocol tracers. */
@Tag("cluster-e2e")
class OutboundOrderRecoveryProcessTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest(name = "outbound order WAL recovery at {0}")
    @EnumSource(OutboundOrderTestNode.KillPoint::class)
    fun `PUBREC order is atomic across process death and stable through retries and owner replacement`(
        point: OutboundOrderTestNode.KillPoint
    ) = SessionProcessTestSupport.withOwnedProcesses { nodes ->
        val nonce = UUID.randomUUID().toString()
        val writer = SessionProcessTestSupport.launch(directory, OutboundOrderTestNode::class.java,
            "write", point.name, nonce, nodes)
        val marker = SessionProcessTestSupport.awaitMarker(writer, directory)
        assertEquals(nonce, marker.getString("nonce"))
        assertEquals(point.name, marker.getString("point"))
        assertEquals(writer.pid(), marker.getLong("pid"))
        assertTrue(marker.getBoolean("checkpointsDisabled"))
        assertTrue(writer.isAlive, "The writer must still hold the chosen native PUBREC commit boundary")
        val provenance = JsonObject(Files.readString(directory.resolve("order.json")))
        assertEquals(provenance, marker.getJsonObject("receipt"))
        assertEquals(1_700_000_000_000L, provenance.getLong("createdAt"))
        writer.destroyForcibly()
        assertTrue(writer.waitFor(15, TimeUnit.SECONDS), "Killed outbound-order writer did not exit")
        assertFalse(writer.isAlive)

        val recovery = SessionProcessTestSupport.launch(directory, OutboundOrderTestNode::class.java,
            "recover", point.name, nonce, nodes)
        assertTrue(recovery.waitFor(90, TimeUnit.SECONDS)) {
            "Outbound-order recovery JVM did not exit: ${SessionProcessTestSupport.logTail(directory, "recover")}"
        }
        assertEquals(0, recovery.exitValue()) { SessionProcessTestSupport.logTail(directory, "recover") }
        assertFalse(recovery.isAlive)
        val report = JsonObject(Files.readString(directory.resolve("recovered.json")))
        assertEquals(nonce, report.getString("nonce"))
        assertEquals(point.name, report.getString("point"))
        assertEquals(recovery.pid(), report.getLong("pid"))
        assertNotEquals(writer.pid(), recovery.pid())
        assertEquals("LOG_ONLY", report.getString("walMode"))
        val expected = when (point) {
            OutboundOrderTestNode.KillPoint.BEFORE_COMMIT -> listOf(2, 1)
            OutboundOrderTestNode.KillPoint.AFTER_COMMIT_BEFORE_RETURN -> listOf(1, 2)
        }
        val initial = report.getJsonArray("initial").map { it as JsonObject }
        assertEquals(expected, initial.map { it.getInteger("packetId") })
        assertEquals(JsonArray(expected), report.getJsonArray("restoredPacketIds"))
        assertEquals(JsonArray(expected), report.getJsonArray("retryPacketIds"))
        assertEquals(JsonArray(listOf(1, 2)), report.getJsonArray("releasedPacketIds"))
        assertEquals(JsonArray(listOf(JsonArray(listOf(1, 2)), JsonArray(listOf(1, 2)))),
            report.getJsonArray("duplicatePacketIds"))
        for (message in initial) {
            val id = message.getInteger("packetId")
            assertEquals("order-$nonce-$id", message.getString("payload"))
            assertEquals(1_700_000_000_000L, message.getLong("createdAt"))
            assertEquals(2, message.getInteger("qos"))
            assertEquals(0, message.getInteger("retryCount"))
            val status = if (point == OutboundOrderTestNode.KillPoint.BEFORE_COMMIT && id == 2)
                "WAITING_FOR_PUBREC" else "WAITING_FOR_PUBCOMP"
            assertEquals(status, message.getString("status"))
        }
        val previous = provenance.getJsonObject("owner")
        val current = report.getJsonObject("owner")
        assertTrue(report.getBoolean("sessionPresent"))
        assertEquals(previous.getString("sessionId"), current.getString("sessionId"))
        assertEquals(previous.getString("clientId"), current.getString("clientId"))
        assertTrue(current.getLong("epoch") > previous.getLong("epoch"))
        assertNotEquals(previous.getString("nodeBootId"), current.getString("nodeBootId"))
        val final = report.getJsonArray("final").map { it as JsonObject }
        assertEquals(listOf(1, 2), final.map { it.getInteger("packetId") })
        for (message in final) {
            assertEquals("order-$nonce-${message.getInteger("packetId")}", message.getString("payload"))
            assertEquals(1_700_000_000_000L, message.getLong("createdAt"))
            assertEquals("WAITING_FOR_PUBCOMP", message.getString("status"))
            assertEquals(2, message.getInteger("retryCount"))
        }
        val evidenceDirectory = Path.of(".scratch", "05-order-process", nonce).toAbsolutePath()
        Files.createDirectories(evidenceDirectory)
        for (name in listOf("order.json", "kill-marker.json", "recovered.json", "write.log", "recover.log",
            "write.args", "recover.args")) {
            Files.copy(directory.resolve(name), evidenceDirectory.resolve(name), StandardCopyOption.REPLACE_EXISTING)
        }
    }
}
