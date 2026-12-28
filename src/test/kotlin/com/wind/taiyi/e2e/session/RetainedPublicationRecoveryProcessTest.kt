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
import java.nio.file.StandardCopyOption
import java.util.UUID
import java.util.concurrent.TimeUnit

/** Real retained/work WAL rollback and commit, observed through public exact and wildcard queries. */
@Tag("cluster-e2e")
class RetainedPublicationRecoveryProcessTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest(name = "durable retained mutation recovery at {0}")
    @EnumSource(RetainedPublicationTestNode.KillPoint::class)
    fun `retained mutation and replay progress recover atomically without replacing a newer retained value`(
        point: RetainedPublicationTestNode.KillPoint
    ) = SessionProcessTestSupport.withOwnedProcesses { nodes ->
        val nonce = UUID.randomUUID().toString()
        val writer = SessionProcessTestSupport.launch(directory, RetainedPublicationTestNode::class.java,
            "write", point.name, nonce, nodes)
        val marker = SessionProcessTestSupport.awaitMarker(writer, directory)
        assertEquals(nonce, marker.getString("nonce"))
        assertEquals(point.name, marker.getString("point"))
        assertEquals(writer.pid(), marker.getLong("pid"))
        assertTrue(marker.getBoolean("checkpointsDisabled"))
        assertTrue(writer.isAlive, "The writer must still hold the selected retained transaction boundary")
        val provenance = JsonObject(Files.readString(directory.resolve("retained.json")))
        assertEquals(provenance, marker.getJsonObject("receipt"))
        assertEquals(point.mode, provenance.getString("mode"))
        assertEquals(point.name, provenance.getString("point"))
        assertEquals(nonce, provenance.getString("nonce"))
        val original = requireNotNull(provenance.getJsonObject("original"))
        val deadline = original.getLong("expiryStartedAtMillis") + 300_000L
        assertEquals(deadline, provenance.getLong("expectedDeadlineMillis"))
        assertEquals(5_000L, original.getLong("firstPublishedAtMillis") - original.getLong("expiryStartedAtMillis"))
        writer.destroyForcibly()
        assertTrue(writer.waitFor(15, TimeUnit.SECONDS), "Killed retained publication writer did not exit")
        assertFalse(writer.isAlive)

        val recovery = SessionProcessTestSupport.launch(directory, RetainedPublicationTestNode::class.java,
            "recover", point.name, nonce, nodes)
        assertTrue(recovery.waitFor(90, TimeUnit.SECONDS)) {
            "Retained recovery JVM did not exit: ${SessionProcessTestSupport.logTail(directory, "recover")}"
        }
        assertEquals(0, recovery.exitValue()) { SessionProcessTestSupport.logTail(directory, "recover") }
        assertFalse(recovery.isAlive)
        val report = JsonObject(Files.readString(directory.resolve("recovered.json")))
        assertEquals(nonce, report.getString("nonce"))
        assertEquals(point.mode, report.getString("mode"))
        assertEquals("recover", report.getString("processMode"))
        assertEquals(point.name, report.getString("point"))
        assertEquals(recovery.pid(), report.getLong("pid"))
        assertNotEquals(writer.pid(), recovery.pid())
        assertEquals("LOG_ONLY", report.getString("walMode"))
        assertEquals(point.committed, report.getBoolean("committed"))
        assertEquals(original, report.getJsonObject("original"))
        val reclaimed = requireNotNull(report.getJsonObject("reclaimed"))
        assertEquals(original.getString("publicationId"), reclaimed.getString("publicationId"))
        assertNotEquals(original.getString("claimId"), reclaimed.getString("claimId"))
        assertTrue(reclaimed.getInteger("attempt") > original.getInteger("attempt"))
        for (field in listOf("sourceOwner", "source", "publication", "expiryStartedAtMillis", "firstPublishedAtMillis")) {
            assertEquals(original.getValue(field), reclaimed.getValue(field), "Reclaim must preserve $field")
        }
        assertEquals(original.getLong("leaseUntilMillis") + 1, report.getLong("recoveryTimeMillis"))
        assertEquals(deadline, report.getLong("expectedDeadlineMillis"))
        val originalPayload = if (point.deleting) null else "A-$nonce"
        assertObservation(report.getJsonObject("preRetry"),
            if (point.committed) originalPayload else "OLD-$nonce",
            if (point.committed && !point.deleting) deadline else null, nonce)
        assertObservation(report.getJsonObject("beforeRetry"), "B-$nonce", null, nonce)
        assertObservation(report.getJsonObject("afterRetry"),
            if (point.committed) "B-$nonce" else originalPayload,
            if (!point.committed && !point.deleting) deadline else null, nonce)
        assertObservation(report.getJsonObject("afterRepeat"), "C-$nonce", null, nonce)
        assertObservation(report.getJsonObject("afterCompletion"), "C-$nonce", null, nonce)
        val evidenceDirectory = Path.of(".scratch", "05-retained-process", nonce).toAbsolutePath()
        Files.createDirectories(evidenceDirectory)
        for (name in listOf("retained.json", "kill-marker.json", "recovered.json", "write.log", "recover.log",
            "write.args", "recover.args")) {
            Files.copy(directory.resolve(name), evidenceDirectory.resolve(name), StandardCopyOption.REPLACE_EXISTING)
        }
    }

    private fun assertObservation(observation: JsonObject, payload: String?, deadline: Long?, nonce: String) {
        val exact = observation.getJsonObject("exact")
        val wildcard = requireNotNull(observation.getJsonObject("wildcard"))
        assertEquals(payload, exact?.getString("payload"))
        assertEquals(deadline, exact?.getLong("expiresAtMillis"))
        assertEquals(if (payload == null) setOf(RetainedPublicationTestNode.SENTINEL_TOPIC)
            else setOf(RetainedPublicationTestNode.TOPIC, RetainedPublicationTestNode.SENTINEL_TOPIC), wildcard.fieldNames())
        assertEquals(exact, wildcard.getJsonObject(RetainedPublicationTestNode.TOPIC))
        val sentinel = requireNotNull(observation.getJsonObject("sentinelExact"))
        assertEquals("SENTINEL-$nonce", sentinel.getString("payload"))
        assertEquals(null, sentinel.getValue("expiresAtMillis"))
        assertEquals(sentinel, wildcard.getJsonObject(RetainedPublicationTestNode.SENTINEL_TOPIC))
    }
}
