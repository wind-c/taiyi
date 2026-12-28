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
import java.util.Base64
import java.util.UUID
import java.util.concurrent.TimeUnit

/** Real TCP acceptance and LOG_ONLY WAL replay after JVM death; this is not a host-power-loss test. */
@Tag("cluster-e2e")
class Qos2PublicationRecoveryProcessTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest(name = "QoS2 release WAL recovery at {0}")
    @EnumSource(Qos2PublicationTestNode.KillPoint::class)
    fun `a released publication survives JVM death and duplicate TCP PUBREL reaches one subscriber`(
        point: Qos2PublicationTestNode.KillPoint
    ) {
        val nonce = UUID.randomUUID().toString()
        SessionProcessTestSupport.withOwnedProcesses { nodes ->
            val writer = SessionProcessTestSupport.launch(directory, Qos2PublicationTestNode::class.java,
                "write", point.name, nonce, nodes)
            val marker = SessionProcessTestSupport.awaitMarker(writer, directory)
            assertEquals(writer.pid(), marker.getLong("pid"))
            assertEquals(nonce, marker.getString("nonce"))
            assertEquals(point.name, marker.getString("point"))
            assertTrue(marker.getBoolean("checkpointsDisabled"))
            assertTrue(marker.getJsonObject("receipt").getBoolean("pubrecReceived"))
            assertFalse(marker.getJsonObject("receipt").getBoolean("pubcompReceived"))
            val admittedMetadata = Qos2PublicationTestNode.publicationMetadata(nonce)
            val recordedPlan = JsonArray().add(JsonObject().put("id", Qos2PublicationTestNode.HANDLER_ID)
                .put("version", Qos2PublicationTestNode.HANDLER_VERSION))
            assertEquals(admittedMetadata, marker.getJsonObject("receipt").getJsonObject("metadata"))
            assertEquals(recordedPlan, marker.getJsonObject("receipt").getJsonArray("handlers"))
            assertEquals(1, marker.getJsonObject("receipt").getInteger("admissionCalls"))
            val admittedFollowing = marker.getJsonObject("receipt").getJsonObject("following")
            assertNotEquals(marker.getJsonObject("receipt").getString("exchangeId"), admittedFollowing.getString("exchangeId"))
            assertEquals(Qos2PublicationTestNode.followingMetadata(nonce), admittedFollowing.getJsonObject("metadata"))
            assertEquals(recordedPlan, admittedFollowing.getJsonArray("handlers"))
            assertTrue(admittedFollowing.getBoolean("pubrecReceived"))
            assertTrue(admittedFollowing.getBoolean("pubcompReceived"), "The later exchange must commit before the original release gate")
            assertEquals(2, marker.getJsonObject("receipt").getInteger("totalAdmissionCalls"))
            assertTrue(writer.isAlive, "The real release commit gate must still be held")
            writer.destroyForcibly()
            assertTrue(writer.waitFor(15, TimeUnit.SECONDS), "Killed QoS2 writer did not exit")
            assertFalse(writer.isAlive)

            val recovery = SessionProcessTestSupport.launch(directory, Qos2PublicationTestNode::class.java,
                "recover", point.name, nonce, nodes)
            assertTrue(recovery.waitFor(90, TimeUnit.SECONDS)) {
                "QoS2 recovery JVM did not exit: ${SessionProcessTestSupport.logTail(directory, "recover")}"
            }
            assertEquals(0, recovery.exitValue()) { SessionProcessTestSupport.logTail(directory, "recover") }
            val result = JsonObject(Files.readString(directory.resolve("recovered.json")))
            assertEquals(recovery.pid(), result.getLong("pid"))
            assertNotEquals(writer.pid(), recovery.pid())
            assertEquals(nonce, result.getString("nonce"))
            assertEquals(point.name, result.getString("point"))
            assertEquals("LOG_ONLY", result.getString("walMode"))
            assertTrue(result.getBoolean("sessionPresent"))
            assertEquals(marker.getJsonObject("receipt").getJsonObject("owner").getString("sessionId"), result.getString("sessionId"))
            val exchangeId = marker.getJsonObject("receipt").getString("exchangeId")
            assertEquals(exchangeId, result.getString("exchangeId"))
            assertEquals("qos2:$exchangeId", result.getString("publicationId"))
            assertEquals(if (point.committed) "RELEASED" else "WAITING", result.getString("initialState"))
            assertEquals("RELEASED", result.getString("state"))
            assertEquals(Base64.getEncoder().encodeToString(Qos2PublicationTestNode.payload(nonce)), result.getString("receivedPayload"))
            assertEquals("application/x-qos2", result.getString("contentType"))
            assertEquals(2, result.getInteger("claimed"))
            assertEquals(2, result.getInteger("completed"))
            assertTrue(result.getBoolean("duplicatePubrelIdempotent"))
            assertEquals(0, result.getInteger("admissionCalls"), "Recovery must not rerun admission")
            assertEquals(2, result.getInteger("handlerCalls"))
            val handled = result.getJsonObject("handled")
            assertEquals(recovery.pid(), handled.getLong("resolverPid"), "The new JVM must resolve the recorded handler")
            assertEquals(Qos2PublicationTestNode.HANDLER_ID, handled.getString("handlerId"))
            assertEquals(Qos2PublicationTestNode.HANDLER_VERSION, handled.getInteger("handlerVersion"))
            assertEquals("qos2:$exchangeId", handled.getString("publicationId"))
            assertEquals(Qos2PublicationTestNode.CLIENT_ID, handled.getString("sourceClientId"))
            assertEquals(admittedMetadata, handled.getJsonObject("metadata"))
            assertEquals(recordedPlan, handled.getJsonArray("handlers"))

            val following = result.getJsonObject("following")
            val followingExchangeId = admittedFollowing.getString("exchangeId")
            assertEquals(followingExchangeId, following.getString("exchangeId"))
            assertEquals(admittedFollowing.getLong("receivedAtMillis"), following.getLong("receivedAtMillis"))
            assertEquals("qos2:$followingExchangeId", following.getString("publicationId"))
            assertEquals("RELEASED", following.getString("initialState"))
            assertEquals("RELEASED", following.getString("state"))
            val orderedIds = JsonArray().add("qos2:$exchangeId").add("qos2:$followingExchangeId")
            assertEquals(orderedIds, result.getJsonArray("publicationOrder"))
            assertEquals(orderedIds, result.getJsonArray("claimedOrder"))
            assertEquals(orderedIds, result.getJsonArray("completedOrder"))
            assertEquals(JsonArray()
                .add(Base64.getEncoder().encodeToString(Qos2PublicationTestNode.payload(nonce)))
                .add(Base64.getEncoder().encodeToString(Qos2PublicationTestNode.followingPayload(nonce))),
                result.getJsonArray("receivedPayloads"), "Recovered TCP publications must preserve A then B")
            val followingHandled = following.getJsonObject("handled")
            assertEquals(recovery.pid(), followingHandled.getLong("resolverPid"))
            assertEquals(Qos2PublicationTestNode.HANDLER_ID, followingHandled.getString("handlerId"))
            assertEquals(Qos2PublicationTestNode.HANDLER_VERSION, followingHandled.getInteger("handlerVersion"))
            assertEquals("qos2:$followingExchangeId", followingHandled.getString("publicationId"))
            assertEquals(Qos2PublicationTestNode.CLIENT_ID, followingHandled.getString("sourceClientId"))
            assertEquals(admittedFollowing.getJsonObject("metadata"), followingHandled.getJsonObject("metadata"))
            assertEquals(recordedPlan, followingHandled.getJsonArray("handlers"))
        }
    }
}
