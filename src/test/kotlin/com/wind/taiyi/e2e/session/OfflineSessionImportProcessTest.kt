package com.wind.taiyi.e2e.session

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
import java.util.UUID
import java.util.concurrent.TimeUnit

/** Real import WAL recovery and first MQTT CONNECT; this does not simulate host power loss. */
@Tag("cluster-e2e")
class OfflineSessionImportProcessTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest(name = "offline session import recovery at {0}")
    @EnumSource(OfflineSessionImportTestNode.KillPoint::class)
    fun `offline import is atomic durable idempotent and usable after process death`(
        point: OfflineSessionImportTestNode.KillPoint
    ) = SessionProcessTestSupport.withOwnedProcesses { nodes ->
        val nonce = UUID.randomUUID().toString()
        val writer = SessionProcessTestSupport.launch(directory, OfflineSessionImportTestNode::class.java,
            "write", point.name, nonce, nodes)
        val marker = SessionProcessTestSupport.awaitMarker(writer, directory)
        assertEquals(nonce, marker.getString("nonce"))
        assertEquals(point.name, marker.getString("point"))
        assertEquals(writer.pid(), marker.getLong("pid"))
        assertTrue(marker.getBoolean("checkpointsDisabled"), "Native checkpoint disable must precede target writes")
        assertTrue(writer.isAlive, "Writer must still hold the selected import boundary")
        if (point == OfflineSessionImportTestNode.KillPoint.AFTER_RECEIPT) {
            val receipt = marker.getJsonObject("receipt")
            assertEquals(OfflineSessionImportTestNode.request().importId, receipt.getString("importId"))
            assertEquals(OfflineSessionImportTestNode.request().sourceDigest, receipt.getString("sourceDigest"))
            assertTrue(receipt.getString("dataDigest").matches(Regex("[0-9a-f]{64}")))
        }
        writer.destroyForcibly()
        assertTrue(writer.waitFor(15, TimeUnit.SECONDS), "Killed import writer did not exit")
        assertFalse(writer.isAlive)

        val recovery = SessionProcessTestSupport.launch(directory, OfflineSessionImportTestNode::class.java,
            "recover", point.name, nonce, nodes)
        assertTrue(recovery.waitFor(90, TimeUnit.SECONDS)) {
            "Import recovery JVM did not exit: ${SessionProcessTestSupport.logTail(directory, "recover")}"
        }
        assertEquals(0, recovery.exitValue()) { SessionProcessTestSupport.logTail(directory, "recover") }
        val report = JsonObject(Files.readString(directory.resolve("recovered.json")))
        assertEquals(nonce, report.getString("nonce"))
        assertEquals(point.name, report.getString("point"))
        assertEquals(recovery.pid(), report.getLong("pid"))
        assertNotEquals(writer.pid(), recovery.pid())
        assertEquals("LOG_ONLY", report.getString("walMode"))
        assertEquals(point.committed, report.getBoolean("committed"))
        assertInventory(report.getJsonObject("initialInventory"), point.committed)
        assertInventory(report.getJsonObject("beforeRetryInventory"), true)
        assertEquals(report.getJsonObject("beforeRetryInventory"), report.getJsonObject("afterRetryInventory"))
        assertEquals(report.getJsonObject("beforeRetryInventory"), report.getJsonObject("afterConflictInventory"))
        assertTrue(report.getBoolean("retryIdempotent"))
        assertTrue(report.getBoolean("conflictRejected"))
        assertEquals(0L, report.getLong("cleanupRecords"))
        assertEquals(0L, report.getLong("willRecords"))
        val request = OfflineSessionImportTestNode.request()
        val receipt = report.getJsonObject("receipt")
        assertEquals(request.importId, receipt.getString("importId"))
        assertEquals(request.sourceDigest, receipt.getString("sourceDigest"))
        assertTrue(receipt.getString("dataDigest").matches(Regex("[0-9a-f]{64}")))
        if (point == OfflineSessionImportTestNode.KillPoint.AFTER_RECEIPT) {
            assertEquals(marker.getJsonObject("receipt"), receipt, "Recovery must preserve the acknowledged receipt")
        }
        val network = report.getJsonObject("network")
        listOf("realConnect", "sessionPresent", "replayedPublish", "replayedPubrel", "inboundPubcomp", "subscriptionDelivery",
            "inboundDeliveredOnce", "activeRetryPreserved")
            .forEach { field -> assertTrue(network.getBoolean(field) == true, "Missing network proof: $field") }
        assertEquals(request.sessionId, network.getString("sessionId"))
    }

    private fun assertInventory(inventory: JsonObject, imported: Boolean) {
        assertEquals(if (imported) 1L else 0L, inventory.getLong("headers"))
        assertEquals(if (imported) 2L else 0L, inventory.getLong("subscriptions"))
        assertEquals(0L, inventory.getLong("inbound"))
        assertEquals(if (imported) 2L else 0L, inventory.getLong("outbound"))
        assertTrue(inventory.getLong("topologyVersion") > 0)
    }
}
