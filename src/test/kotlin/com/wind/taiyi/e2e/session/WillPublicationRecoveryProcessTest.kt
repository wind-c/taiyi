package com.wind.taiyi.e2e.session

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeUnit

/** Real LOG_ONLY WAL recovery followed by production maintenance and a TCP subscriber. */
@Tag("cluster-e2e")
class WillPublicationRecoveryProcessTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest
    @ValueSource(strings = ["PENDING", "IN_FLIGHT"])
    fun `a committed Will survives JVM death and reaches a TCP subscriber`(point: String) {
        val nonce = UUID.randomUUID().toString()
        SessionProcessTestSupport.withOwnedProcesses { nodes ->
            val writer = SessionProcessTestSupport.launch(directory, WillPublicationTestNode::class.java,
                "write", point, nonce, nodes)
            val marker = SessionProcessTestSupport.awaitMarker(writer, directory)
            assertEquals(writer.pid(), marker.getLong("pid"))
            assertEquals(nonce, marker.getString("nonce"))
            assertEquals(point, marker.getString("point"))
            assertTrue(marker.getBoolean("checkpointsDisabled"))
            if (point == "IN_FLIGHT") {
                assertTrue(System.currentTimeMillis() < marker.getJsonObject("receipt").getLong("leaseUntilMillis"),
                    "The dispatcher must die while its claim is still leased")
            }
            writer.destroyForcibly()
            assertTrue(writer.waitFor(15, TimeUnit.SECONDS))

            val reader = SessionProcessTestSupport.launch(directory, WillPublicationTestNode::class.java,
                "recover", point, nonce, nodes)
            assertTrue(reader.waitFor(90, TimeUnit.SECONDS)) {
                SessionProcessTestSupport.logTail(directory, "recover")
            }
            assertEquals(0, reader.exitValue()) { SessionProcessTestSupport.logTail(directory, "recover") }
            val result = JsonObject(Files.readString(directory.resolve("recovered.json")))
            assertEquals(nonce, result.getString("nonce"))
            assertEquals(point, result.getString("point"))
            assertNotEquals(writer.pid(), result.getLong("pid"))
            assertEquals("COMPLETED", result.getString("state"))
            assertEquals("offline-$nonce", result.getString("receivedPayload"))
            assertEquals("LOG_ONLY", result.getString("walMode"))
        }
    }
}
