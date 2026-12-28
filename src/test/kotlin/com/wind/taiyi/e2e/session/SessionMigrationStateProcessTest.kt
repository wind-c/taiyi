package com.wind.taiyi.e2e.session

import com.wind.taiyi.storage.ignite.SessionMigrationPhase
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

/** LOG_ONLY JVM-crash recovery; this does not simulate host power loss or business-data import. */
@Tag("cluster-e2e")
class SessionMigrationStateProcessTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest(name = "control-plane WAL recovery at {0}")
    @EnumSource(SessionMigrationStateTestNode.KillPoint::class)
    fun `committed control state survives process death and unfinished transactions roll back`(
        point: SessionMigrationStateTestNode.KillPoint
    ) {
        val nonce = UUID.randomUUID().toString()
        SessionProcessTestSupport.withOwnedProcesses { nodes ->
            val writer = SessionProcessTestSupport.launch(directory, SessionMigrationStateTestNode::class.java,
                "write", point.name, nonce, nodes)
            val marker = SessionProcessTestSupport.awaitMarker(writer, directory)
            assertEquals(nonce, marker.getString("nonce"))
            assertEquals(point.name, marker.getString("point"))
            assertEquals(writer.pid(), marker.getLong("pid"))
            assertTrue(marker.getBoolean("checkpointsDisabled"), "Kill marker must follow native checkpoint disable completion")
            assertTrue(writer.isAlive, "The writer must still hold the exact commit gate before termination")

            writer.destroyForcibly()
            assertTrue(writer.waitFor(15, TimeUnit.SECONDS), "Killed writer did not exit")
            assertFalse(writer.isAlive)

            val recovered = SessionProcessTestSupport.launch(directory, SessionMigrationStateTestNode::class.java,
                "recover", point.name, nonce, nodes)
            assertTrue(recovered.waitFor(90, TimeUnit.SECONDS)) {
                "Recovery JVM did not exit: ${SessionProcessTestSupport.logTail(directory, "recover")}"
            }
            assertEquals(0, recovered.exitValue()) { SessionProcessTestSupport.logTail(directory, "recover") }
            val result = JsonObject(Files.readString(directory.resolve("recovered.json")))
            assertEquals(nonce, result.getString("nonce"))
            assertEquals(point.name, result.getString("point"))
            assertEquals(recovered.pid(), result.getLong("pid"))
            assertNotEquals(writer.pid(), recovered.pid())
            assertEquals("LOG_ONLY", result.getString("walMode"))
            assertEquals(point.recoveredPhase?.name, result.getString("phase"))
            assertEquals(point.recoveredPhase != SessionMigrationPhase.PREPARING, result.getBoolean("ready"))
            assertEquals(if (point.recoveredPhase == null) null else
                SessionMigrationStateTestNode.planJson(SessionMigrationStateTestNode.plan()), result.getJsonObject("plan"))
        }
    }
}
