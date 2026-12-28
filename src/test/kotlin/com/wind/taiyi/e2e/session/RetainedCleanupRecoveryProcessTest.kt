package com.wind.taiyi.e2e.session

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeUnit

/** Persisted physical expiry deletion survives writer death without deleting retained replacements. */
@Tag("cluster-e2e")
class RetainedCleanupRecoveryProcessTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun `bounded retained cleanup survives writer death and preserves later same topic data`(): Unit =
        SessionProcessTestSupport.withOwnedProcesses { nodes ->
            val nonce = UUID.randomUUID().toString()
            val point = RetainedCleanupTestNode.POINT
            val evidenceDirectory = Path.of(".scratch", "05-retained-cleanup-process", nonce).toAbsolutePath()
            Files.createDirectories(evidenceDirectory.parent)
            Files.createDirectory(evidenceDirectory)
            var primaryFailure: Throwable? = null
            try {
                val writer = SessionProcessTestSupport.launch(directory, RetainedCleanupTestNode::class.java,
                    "write", point, nonce, nodes)
                val marker = SessionProcessTestSupport.awaitMarker(writer, directory)
                assertEquals(nonce, marker.getString("nonce"))
                assertEquals(point, marker.getString("point"))
                assertEquals(writer.pid(), marker.getLong("pid"))
                assertTrue(marker.getBoolean("checkpointsDisabled"))
                assertTrue(writer.isAlive, "The writer must still hold the completed cleanup boundary")
                val provenance = JsonObject(Files.readString(directory.resolve("cleanup.json")))
                assertEquals(provenance, marker.getJsonObject("receipt"))
                assertEquals(writer.pid(), provenance.getLong("pid"))
                assertEquals(nonce, provenance.getString("nonce"))
                assertEquals("write", provenance.getString("processMode"))
                assertEquals(point, provenance.getString("point"))
                val baseTime = requireNotNull(provenance.getLong("baseTimeMillis"))
                assertEquals(baseTime + 2_000L, provenance.getLong("sweepTimeMillis"))
                assertEquals(baseTime + 3_600_000L, provenance.getLong("futureDeadlineMillis"))
                assertSteps(provenance, "steps", 4, 2)
                assertExpiredAbsent(provenance)
                assertObservation(provenance.getJsonObject("afterCleanup"), nonce, baseTime, replacement = false)

                writer.destroyForcibly()
                assertTrue(writer.waitFor(15, TimeUnit.SECONDS), "Killed retained cleanup writer did not exit")
                assertFalse(writer.isAlive)
                val recovery = SessionProcessTestSupport.launch(directory, RetainedCleanupTestNode::class.java,
                    "recover", point, nonce, nodes)
                assertTrue(recovery.waitFor(90, TimeUnit.SECONDS)) {
                    "Retained cleanup recovery JVM did not exit: ${SessionProcessTestSupport.logTail(directory, "recover")}"
                }
                assertEquals(0, recovery.exitValue()) { SessionProcessTestSupport.logTail(directory, "recover") }
                assertFalse(recovery.isAlive)
                val report = JsonObject(Files.readString(directory.resolve("recovered.json")))
                assertEquals(nonce, report.getString("nonce"))
                assertEquals(point, report.getString("point"))
                assertEquals("recover", report.getString("processMode"))
                assertEquals(recovery.pid(), report.getLong("pid"))
                assertNotEquals(writer.pid(), recovery.pid())
                assertEquals("LOG_ONLY", report.getString("walMode"))
                assertEquals(provenance, report.getJsonObject("provenance"))
                assertEquals(baseTime, report.getLong("baseTimeMillis"))
                assertEquals(baseTime + 2_000L, report.getLong("sweepTimeMillis"))
                assertEquals(baseTime + 3_600_000L, report.getLong("futureDeadlineMillis"))
                assertExpiredAbsent(report)
                assertObservation(report.getJsonObject("afterRecovery"), nonce, baseTime, replacement = false)
                assertSteps(report, "replacementSteps", 3, 0)
                assertObservation(report.getJsonObject("afterReplacement"), nonce, baseTime, replacement = true)
            } catch (failure: Throwable) {
                primaryFailure = failure
                throw failure
            } finally {
                val copyFailures = mutableListOf<Throwable>()
                for (name in listOf("cleanup.json", "kill-marker.json", "recovered.json", "write.log", "recover.log",
                    "write.args", "recover.args")) {
                    runCatching {
                        val source = directory.resolve(name)
                        if (primaryFailure == null) check(Files.isRegularFile(source)) { "Missing successful process evidence: $name" }
                        if (Files.isRegularFile(source)) Files.copy(source, evidenceDirectory.resolve(name))
                    }.onFailure { copyFailures.add(it) }
                }
                if (copyFailures.isNotEmpty()) {
                    val copyFailure = IllegalStateException("Failed to collect retained cleanup process evidence", copyFailures.first())
                    copyFailures.drop(1).forEach(copyFailure::addSuppressed)
                    primaryFailure?.addSuppressed(copyFailure) ?: throw copyFailure
                }
            }
        }

    private fun assertExpiredAbsent(report: JsonObject) {
        val removals = requireNotNull(report.getJsonObject("expiredRemovalResults"))
        assertEquals(setOf(RetainedCleanupTestNode.EXPIRED_A, RetainedCleanupTestNode.EXPIRED_B), removals.fieldNames())
        removals.fieldNames().forEach { topic -> assertFalse(removals.getBoolean(topic), topic) }
    }

    private fun assertSteps(report: JsonObject, field: String, count: Int, removed: Int) {
        val steps = requireNotNull(report.getJsonArray(field))
        assertEquals(count, steps.size())
        var totalRemoved = 0
        repeat(count) { index ->
            val step = steps.getJsonObject(index)
            assertEquals(1, step.getInteger("scanned"))
            assertEquals(0, step.getInteger("failedRecords"))
            assertEquals(index < count - 1, step.getBoolean("scanIncomplete"))
            totalRemoved += step.getInteger("removed")
        }
        assertEquals(removed, totalRemoved)
    }

    private fun assertObservation(observation: JsonObject, nonce: String, baseTime: Long, replacement: Boolean) {
        val exact = requireNotNull(observation.getJsonObject("exact"))
        val wildcard = requireNotNull(observation.getJsonObject("wildcard"))
        val topics = if (replacement) setOf(RetainedCleanupTestNode.SENTINEL, RetainedCleanupTestNode.FUTURE,
            RetainedCleanupTestNode.EXPIRED_A) else setOf(RetainedCleanupTestNode.SENTINEL, RetainedCleanupTestNode.FUTURE)
        assertEquals(topics, exact.fieldNames())
        assertEquals(topics, wildcard.fieldNames())
        for (topic in topics) {
            val message = requireNotNull(exact.getJsonObject(topic))
            assertEquals(message, wildcard.getJsonObject(topic))
            assertEquals(topic, message.getString("topic"))
            assertEquals(1, message.getInteger("qos"))
            assertTrue(message.getBoolean("retain"))
            val future = topic == RetainedCleanupTestNode.FUTURE
            if (future) {
                assertEquals(baseTime + 3_600_000L, requireNotNull(message.getLong("expiresAtMillis")))
                assertEquals(3_598L, requireNotNull(message.getLong("expiryIntervalSeconds")))
            } else {
                assertNull(message.getLong("expiresAtMillis"))
                assertNull(message.getLong("expiryIntervalSeconds"))
            }
            val payload = when (topic) {
                RetainedCleanupTestNode.SENTINEL -> "SENTINEL-$nonce"
                RetainedCleanupTestNode.FUTURE -> "FUTURE-$nonce"
                else -> "REPLACEMENT-$nonce"
            }
            assertEquals(payload, message.getString("payload"))
        }
    }
}
