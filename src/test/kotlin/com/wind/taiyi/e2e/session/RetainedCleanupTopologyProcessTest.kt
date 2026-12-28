package com.wind.taiyi.e2e.session

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.apache.ignite.events.EventType
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeUnit

/** A real remote scan participant dies while the survivor holds its first production batch. */
@Tag("cluster-e2e")
class RetainedCleanupTopologyProcessTest {
    @TempDir
    lateinit var directory: Path

    @Test
    fun `survivor retained cleanup reopens its cursor after a real query node departs and removes unread expired data`(): Unit =
        SessionProcessTestSupport.withOwnedProcesses { owned ->
            val nonce = UUID.randomUUID().toString()
            val evidence = Path.of(".scratch", "05-retained-cleanup-topology-process", nonce).toAbsolutePath()
            Files.createDirectories(evidence.parent)
            Files.createDirectory(evidence)
            val events = JsonArray()
            val children = linkedMapOf<String, Process>()
            val channels = mutableListOf<Control>()
            var primary: Throwable? = null
            ServerSocket().use { server ->
                server.bind(InetSocketAddress("127.0.0.1", 0))
                server.soTimeout = 90_000
                try {
                    val peerDirectory = Files.createDirectory(directory.resolve("peer"))
                    val peer = SessionProcessTestSupport.launch(peerDirectory, RetainedCleanupTopologyTestNode::class.java,
                        "peer", "QUERY_NODE_DEPARTURE", nonce, owned, listOf(server.localPort.toString()))
                    children["peer"] = peer
                    val peerControl = Control(server.accept(), "peer", peer, nonce, events).also(channels::add)
                    val ready = peerControl.receive("READY").also { save("peer-ready.json", it) }
                    val peerNodeId = ready.getString("nodeId")
                    val survivorDirectory = Files.createDirectory(directory.resolve("survivor"))
                    val survivor = SessionProcessTestSupport.launch(survivorDirectory, RetainedCleanupTopologyTestNode::class.java,
                        "survivor", "QUERY_NODE_DEPARTURE", nonce, owned,
                        listOf(server.localPort.toString(), ready.getInteger("discoveryPort").toString(), peerNodeId))
                    children["survivor"] = survivor
                    val survivorControl = Control(server.accept(), "survivor", survivor, nonce, events).also(channels::add)
                    val held = survivorControl.receive("CURSOR_HELD").also { save("held.json", it) }
                    val survivorNodeId = held.getString("nodeId")
                    assertEquals(setOf(peerNodeId, survivorNodeId), held.getJsonArray("members").toSet())
                    assertEquals(peerNodeId, held.getString("expiredPrimaryNodeId"))
                    assertTrue(held.getBoolean("backupPresent"))
                    assertEquals("PARTITIONED", held.getString("cacheMode"))
                    assertEquals(1, held.getInteger("backups"))
                    assertEquals(setOf("retained-topology-peer-$nonce", "retained-topology-survivor-$nonce"),
                        held.getJsonArray("baselineIds").toSet())
                    assertEquals(JsonObject().put("scanned", 64).put("removed", 0).put("failedRecords", 0)
                        .put("scanIncomplete", true), held.getJsonObject("firstStep"))
                    val initialCursors = held.getJsonObject("cursors")
                    assertEquals(1, initialCursors.getInteger("opened"))
                    assertEquals(0, initialCursors.getInteger("closed"))
                    assertEquals(1, initialCursors.getInteger("active"))

                    // The peer runs no queries. Its native event proves this held scan reached the remote JVM.
                    peerControl.command("OBSERVE_QUERY")
                    val remote = peerControl.receive("REMOTE_SCAN").also { save("remote-scan.json", it) }
                    assertEquals(peerNodeId, remote.getString("eventNodeId"))
                    assertEquals("SCAN", remote.getString("queryType"))
                    assertEquals("RETAINED_MESSAGES", remote.getString("cacheName"))
                    assertTrue(remote.getInteger("eventCount") >= 1)

                    survivorControl.command("MUTATE")
                    val mutated = survivorControl.receive("MUTATED").also { save("mutated.json", it) }
                    assertTrue(mutated.getBoolean("replacementSaved"))
                    assertTrue(mutated.getBoolean("unreadExpiredSaved"))
                    assertEquals(initialCursors, mutated.getJsonObject("cursors"), "The original cursor remains held")
                    peer.destroyForcibly()
                    assertTrue(peer.waitFor(15, TimeUnit.SECONDS), "Owned query peer did not terminate")
                    assertFalse(peer.isAlive)

                    survivorControl.command("AWAIT_DEPARTURE")
                    val departed = survivorControl.receive("TOPOLOGY_LEFT").also { save("departure.json", it) }
                    assertEquals(peerNodeId, departed.getString("departedNodeId"))
                    assertTrue(departed.getInteger("eventType") in setOf(EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED))
                    assertTrue(departed.getLong("topologyVersion") > held.getLong("topologyVersion"))
                    assertEquals(listOf(survivorNodeId), departed.getJsonArray("members").list)

                    survivorControl.command("RESUME")
                    val result = survivorControl.receive("COMPLETE").also { save("result.json", it) }
                    assertTrue(survivor.waitFor(30, TimeUnit.SECONDS), "Survivor did not close its production resources")
                    assertEquals(0, survivor.exitValue()) { SessionProcessTestSupport.logTail(survivorDirectory, "survivor") }
                    assertFalse(survivor.isAlive)
                    assertTrue(result.getBoolean("closed"))
                    assertEquals(65, result.getInteger("preservedFillers"))
                    val removals = result.getJsonObject("expiredRemovalResults")
                    assertEquals(setOf(held.getString("expiredOriginalTopic"), "topology/process/expired-new"), removals.fieldNames())
                    assertTrue(removals.map.all { it.value == false }, "Both expired keys disappeared before any replay read")
                    val steps = result.getJsonArray("steps").map { it as JsonObject }
                    assertTrue(steps.isNotEmpty())
                    assertTrue(steps.all { it.getInteger("scanned") in 0..64 && it.getInteger("failedRecords") == 0 })
                    assertEquals(2, steps.sumOf { it.getInteger("removed") })
                    assertFalse(steps.last().getBoolean("scanIncomplete"))
                    val cursors = result.getJsonObject("cursors")
                    assertTrue(cursors.getInteger("opened") >= 2)
                    assertEquals(cursors.getInteger("opened"), cursors.getInteger("closed"))
                    assertEquals(0, cursors.getInteger("active"))
                    val trace = cursors.getJsonArray("events").map { it as JsonObject }
                    assertEquals(listOf("open", "close", "open"), trace.take(3).map { it.getString("event") })
                    assertEquals(trace[0].getInteger("cursorId"), trace[1].getInteger("cursorId"))
                    assertTrue(trace[2].getLong("topologyVersion") >= departed.getLong("topologyVersion"))
                    val observation = result.getJsonObject("observation")
                    val exact = observation.getJsonObject("exact")
                    assertEquals(exact, observation.getJsonObject("wildcard"))
                    assertEquals(setOf("topology/process/sentinel", "topology/process/future", "topology/process/replaced"), exact.fieldNames())
                    assertEquals("SENTINEL-$nonce", exact.getJsonObject("topology/process/sentinel").getString("payload"))
                    assertEquals("REPLACEMENT-$nonce", exact.getJsonObject("topology/process/replaced").getString("payload"))
                    exact.forEach { (topic, value) ->
                        val message = value as JsonObject
                        assertEquals(topic, message.getString("topic"))
                        assertEquals(1, message.getInteger("qos"))
                        assertTrue(message.getBoolean("retain"))
                        if (topic != "topology/process/future") {
                            assertNull(message.getValue("expiresAtMillis"))
                            assertNull(message.getValue("expiryIntervalSeconds"))
                        }
                    }
                    val future = exact.getJsonObject("topology/process/future")
                    assertEquals("FUTURE-$nonce", future.getString("payload"))
                    assertEquals(held.getLong("baseTimeMillis") + 3_600_000L, future.getLong("expiresAtMillis"))
                    assertEquals(3_598L, future.getLong("expiryIntervalSeconds"))
                } catch (failure: Throwable) {
                    primary = failure
                    throw failure
                } finally {
                    val failures = mutableListOf<Throwable>()
                    channels.asReversed().forEach { control -> runCatching { control.close() }.onFailure(failures::add) }
                    children.values.toList().asReversed().forEach { child ->
                        runCatching {
                            if (child.isAlive) {
                                child.destroyForcibly()
                                check(child.waitFor(15, TimeUnit.SECONDS)) { "Owned topology JVM remains alive" }
                            }
                        }.onFailure(failures::add)
                    }
                    runCatching {
                        save("control-events.json", JsonObject().put("nonce", nonce).put("events", events))
                        save("processes.json", JsonObject().put("nonce", nonce).put("processes", JsonArray(children.map { (role, child) ->
                            JsonObject().put("role", role).put("pid", child.pid()).put("alive", child.isAlive)
                                .put("exitCode", if (child.isAlive) null else child.exitValue())
                        })))
                        Files.walk(directory).use { paths ->
                            paths.filter { Files.isRegularFile(it) && (it.fileName.toString().endsWith(".json") ||
                                it.fileName.toString().endsWith(".args") || it.fileName.toString().endsWith(".log")) }
                                .filter { !it.toString().contains("ignite-work") }.forEach { source ->
                                    val target = evidence.resolve(directory.relativize(source))
                                    Files.createDirectories(target.parent)
                                    Files.copy(source, target)
                                }
                        }
                    }.onFailure(failures::add)
                    if (failures.isNotEmpty()) {
                        val failure = IllegalStateException("Topology process evidence or cleanup failed", failures.first())
                        failures.drop(1).forEach(failure::addSuppressed)
                        primary?.addSuppressed(failure) ?: throw failure
                    }
                }
            }
        }

    private fun save(name: String, value: JsonObject) = SessionProcessTestSupport.publish(directory.resolve(name), value)

    private class Control(
        private val socket: Socket,
        private val role: String,
        private val child: Process,
        private val nonce: String,
        private val events: JsonArray
    ) : AutoCloseable {
        private val reader = socket.getInputStream().bufferedReader(Charsets.UTF_8)
        private val writer = socket.getOutputStream().bufferedWriter(Charsets.UTF_8)

        init { socket.soTimeout = 90_000 }

        fun receive(expected: String): JsonObject {
            val line = StringBuilder()
            while (true) {
                val next = reader.read()
                check(next != -1) { "$role closed its control channel before $expected" }
                if (next == '\n'.code) break
                check(line.length < 32_768) { "Topology control frame is too large" }
                line.append(next.toChar())
            }
            val event = JsonObject(line.toString())
            events.add(event.copy())
            check(event.getString("nonce") == nonce && event.getString("role") == role && event.getLong("pid") == child.pid()) {
                "Unexpected topology process identity: $event"
            }
            check(event.getString("event") == expected) { "Expected $role $expected, received $event" }
            UUID.fromString(event.getString("nodeId"))
            return event
        }

        fun command(command: String) {
            val request = JsonObject().put("nonce", nonce).put("command", command)
            writer.write(request.encode())
            writer.newLine()
            writer.flush()
            events.add(request.copy().put("role", role).put("pid", child.pid()))
        }

        override fun close() = socket.close()
    }
}
