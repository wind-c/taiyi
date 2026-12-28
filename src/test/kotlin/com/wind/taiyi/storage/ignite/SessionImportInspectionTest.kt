package com.wind.taiyi.storage.ignite

import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.OfflineSessionImport
import com.wind.taiyi.storage.OfflineSessionImportEvidence
import com.wind.taiyi.storage.OfflineSessionImportInventory
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.support.OwnedSessionTestStore
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCluster
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterGroup
import org.apache.ignite.cluster.ClusterNode
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.BinaryConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.internal.IgniteNodeAttributes
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito
import org.mockito.kotlin.any
import org.mockito.kotlin.mock
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import java.nio.file.Files
import java.nio.file.Path
import java.security.MessageDigest
import java.util.HexFormat
import java.util.UUID
import java.util.stream.Stream

class SessionImportInspectionTest {
    @TempDir
    lateinit var work: Path

    @Test
    fun `inspect command checks a real server and closes its client before publishing a report`() = runBlocking {
        OwnedSessionTestStore("inspect-cli-server", work.resolve("server"),
            BinaryConfiguration().setCompactFooter(false)).use { store ->
            val server = Ignition.allGrids().single { it.cluster().localNode().id() == store.nodeBootId }
            val request = OfflineSessionImport("cli-import", "ab".repeat(32),
                ClientRecord("cli-device", false, lastLoginAt = 1000), "cli-session", 5, 0xFFFFFFFFL, 2000, true,
                subscriptions = listOf(SubscriptionRecord("old", "cli-device", "inspect/+", 2, "old-node", "inspect")))
            val receipt = store.owned.importOfflineSession(request)
            assertEquals(receipt, store.owned.verifyOfflineSessionImport(request))
            val profile = work.resolve("connection.json")
            val port = (server.configuration().discoverySpi as TcpDiscoverySpi).localPort
            Files.writeString(profile, JsonObject().put("discoverySpi", JsonObject().put("type", "VM")
                .put("ipAddresses", JsonArray().add("127.0.0.1:$port"))).encode())
            val manifest = work.resolve("receipts.json")
            val bytes = JsonObject().put("format", 1).put("receipts", JsonArray().add(JsonObject()
                .put("clientId", "cli-device").put("importId", receipt.importId)
                .put("sourceDigest", receipt.sourceDigest).put("dataDigest", receipt.dataDigest))).encode().toByteArray(Charsets.UTF_8)
            Files.write(manifest, bytes)
            val report = work.resolve("inspection.json")
            val before = rawState(server)

            val result = SessionImportInspection.run(arrayOf("inspect", "--config", profile.toString(),
                "--receipts", manifest.toString(), "--node-id", "cli-inspector", "--work-dir",
                work.resolve("client").toString(), "--report", report.toString()))

            assertEquals("physical-coverage-only", result.getString("scope"))
            assertEquals(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)),
                result.getString("manifestSha256"))
            assertEquals(OfflineSessionImportEvidence.receiptDigest(mapOf(request.client.id to receipt)),
                result.getString("receiptDigest"))
            assertEquals(1L, result.getJsonObject("counts").getLong("headers"))
            assertEquals(1L, result.getJsonObject("counts").getLong("subscriptions"))
            assertEquals(0L, result.getJsonObject("counts").getLong("inbound"))
            assertEquals(0L, result.getJsonObject("counts").getLong("outbound"))
            assertEquals(OfflineSessionImportEvidence.inventoryDigest(
                OfflineSessionImportInventory(1, 1, 0, 0, result.getLong("topologyVersion"))
            ), result.getString("inventoryDigest"))
            assertEquals(result, JsonObject(Files.readString(report)))
            withTimeout(10_000) {
                while (server.cluster().forClients().nodes().isNotEmpty()) delay(10)
            }
            assertEquals(before, rawState(server))
            assertTrue(Ignition.allGrids().contains(server))
            assertFalse(Ignition.allGrids().any { it.name() == "taiyi-session-inspect-cli-inspector" })
        }
    }

    private fun rawState(ignite: Ignite): Map<String, Map<Any, Any>> = ignite.cacheNames().associateWith { name ->
        ignite.cache<Any, Any>(name).withKeepBinary<Any, Any>().associate { it.key to it.value }
    }

    @Test
    fun `failed inventory closes its real client without publishing or changing data`() = runBlocking {
        OwnedSessionTestStore("inspect-cli-failed-server", work.resolve("server"),
            BinaryConfiguration().setCompactFooter(false)).use { store ->
            val server = Ignition.allGrids().single { it.cluster().localNode().id() == store.nodeBootId }
            store.owned.importOfflineSession(OfflineSessionImport("cli-failed-import", "ab".repeat(32),
                ClientRecord("unexpected-device", false, lastLoginAt = 1000), "unexpected-session", 5,
                0xFFFFFFFFL, 2000, true))
            val profile = work.resolve("connection.json")
            val port = (server.configuration().discoverySpi as TcpDiscoverySpi).localPort
            Files.writeString(profile, JsonObject().put("discoverySpi", JsonObject().put("type", "VM")
                .put("ipAddresses", JsonArray().add("127.0.0.1:$port"))).encode())
            val manifest = work.resolve("receipts.json")
            Files.writeString(manifest, """{"format":1,"receipts":[]}""")
            val report = work.resolve("failed-inspection.json")
            val before = rawState(server)

            assertThrows(IllegalStateException::class.java) { SessionImportInspection.run(arguments(manifest, profile, report)) }

            assertFalse(Files.exists(report))
            withTimeout(10_000) {
                while (server.cluster().forClients().nodes().isNotEmpty()) delay(10)
            }
            assertEquals(before, rawState(server))
            assertTrue(Ignition.allGrids().contains(server))
            assertFalse(Ignition.allGrids().any { it.name() == "taiyi-session-inspect-cli-inspector" })
        }
    }

    @Test
    fun `topology changing while capturing servers is rejected before publishing a report`() {
        val manifest = work.resolve("receipts.json")
        Files.writeString(manifest, """{"format":1,"receipts":[]}""")
        val profile = work.resolve("connection.json")
        Files.writeString(profile,
            """{"discoverySpi":{"type":"VM","ipAddresses":["127.0.0.1:47500"]}}""")
        val report = work.resolve("inspection.json")
        val ignite = mock<Ignite>()
        val cluster = mock<IgniteCluster>()
        val serverGroup = mock<ClusterGroup>()
        val client = mock<ClusterNode>()
        val server = mock<ClusterNode>()
        var topologyVersion = 2L
        whenever(ignite.cluster()).thenReturn(cluster)
        whenever(cluster.localNode()).thenReturn(client)
        whenever(client.isClient).thenReturn(true)
        whenever(cluster.state()).thenReturn(ClusterState.ACTIVE)
        whenever(cluster.topologyVersion()).thenAnswer { topologyVersion }
        whenever(cluster.forServers()).thenReturn(serverGroup)
        whenever(serverGroup.nodes()).thenAnswer {
            // The server list is captured across a change; the subsequent inventory itself is stable.
            topologyVersion = 3L
            listOf(server)
        }
        whenever(cluster.nodes()).thenReturn(listOf(client, server))
        listOf(client, server).forEach { node ->
            whenever(node.attribute<Any>(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE))
                .thenReturn(LegacySessionMigrationGuard.SCHEMA_VERSION)
        }
        whenever(server.attribute<Any>(IgniteNodeAttributes.ATTR_AUTHENTICATION_ENABLED)).thenReturn(false)
        whenever(server.id()).thenReturn(UUID.fromString("12345678-1234-1234-1234-123456789abc"))
        whenever(server.consistentId()).thenReturn("inspection-server")

        Mockito.mockStatic(Ignition::class.java).use { ignition ->
            ignition.`when`<Ignite> { Ignition.start(any<IgniteConfiguration>()) }.thenReturn(ignite)

            val failure = assertThrows(IllegalStateException::class.java) {
                SessionImportInspection.run(arguments(manifest, profile, report))
            }

            assertTrue(failure.message.orEmpty().contains("topology"))
            verify(ignite).close()
            assertFalse(Files.exists(report))
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("malformedManifests")
    fun `invalid receipt files fail before reading a connection profile or joining`(scenario: String, content: String) {
        val manifest = work.resolve("receipts.json")
        Files.writeString(manifest, content)
        val report = work.resolve("inspection.json")
        val before = Ignition.allGrids().map { it.name() }.toSet()

        assertThrows(IllegalArgumentException::class.java, { SessionImportInspection.run(
            arguments(manifest, work.resolve("profile-does-not-exist.json"), report)) }, scenario)

        assertFalse(Files.exists(report))
        assertEquals(before, Ignition.allGrids().map { it.name() }.toSet())
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidProfiles")
    fun `invalid discovery profiles never start a node`(scenario: String, content: String) {
        val manifest = work.resolve("receipts.json")
        Files.writeString(manifest, """{"format":1,"receipts":[]}""")
        val profile = work.resolve("profile.json")
        Files.writeString(profile, content)
        val report = work.resolve("inspection.json")
        val before = Ignition.allGrids().map { it.name() }.toSet()

        assertThrows(IllegalArgumentException::class.java, { SessionImportInspection.run(
            arguments(manifest, profile, report)) }, scenario)

        assertFalse(Files.exists(report))
        assertEquals(before, Ignition.allGrids().map { it.name() }.toSet())
    }

    @Test
    fun `existing report is preserved before any connection attempt`() {
        val report = work.resolve("inspection.json")
        Files.writeString(report, "previous-report")

        assertThrows(IllegalArgumentException::class.java) { SessionImportInspection.run(arguments(
            work.resolve("missing-receipts.json"), work.resolve("missing-profile.json"), report)) }

        assertEquals("previous-report", Files.readString(report))
    }

    @Test
    fun `oversized receipt input is rejected before parsing or connecting`() {
        val manifest = work.resolve("receipts.json")
        Files.write(manifest, ByteArray(16 * 1024 * 1024 + 1) { 32 })
        val report = work.resolve("inspection.json")

        val failure = assertThrows(IllegalArgumentException::class.java) { SessionImportInspection.run(arguments(
            manifest, work.resolve("missing-profile.json"), report)) }

        assertTrue(failure.message.orEmpty().contains("exceeds") && failure.message.orEmpty().contains("16777216"))
        assertFalse(Files.exists(report))
    }

    @Test
    fun `malformed UTF8 input is rejected before connection setup`() {
        val manifest = work.resolve("receipts.json")
        Files.write(manifest, byteArrayOf(123, 34, 0xC3.toByte(), 0x28, 34, 58, 49, 125))

        assertThrows(IllegalArgumentException::class.java) { SessionImportInspection.run(arguments(
            manifest, work.resolve("missing-profile.json"), work.resolve("inspection.json"))) }
    }

    @ParameterizedTest
    @ValueSource(strings = ["empty", "command", "duplicate", "unknown", "missing-report", "missing-value"])
    fun `invalid command arguments fail before file access`(scenario: String) {
        val valid = arguments(work.resolve("missing-receipts.json"), work.resolve("missing-profile.json"),
            work.resolve("inspection.json"))
        val invalid = when (scenario) {
            "empty" -> emptyArray()
            "command" -> valid.copyOf().also { it[0] = "import" }
            "duplicate" -> valid.copyOf().also { it[9] = "--config" }
            "unknown" -> valid.copyOf().also { it[9] = "--unknown" }
            "missing-report" -> valid.take(9).toTypedArray()
            else -> valid.take(10).toTypedArray()
        }

        assertThrows(IllegalArgumentException::class.java) { SessionImportInspection.run(invalid) }
    }

    private fun arguments(manifest: Path, profile: Path, report: Path) = arrayOf("inspect",
        "--config", profile.toString(), "--receipts", manifest.toString(), "--node-id", "cli-inspector",
        "--work-dir", work.resolve("client").toString(), "--report", report.toString())

    companion object {
        @JvmStatic
        fun malformedManifests(): Stream<Arguments> {
            val receipt = """{"clientId":"device","importId":"import","sourceDigest":"${"ab".repeat(32)}","dataDigest":"${"cd".repeat(32)}"}"""
            return listOf(
                "unknown field" to """{"format":1,"receipts":[],"extra":true}""",
                "duplicate field" to """{"format":1,"format":1,"receipts":[]}""",
                "trailing object" to """{"format":1,"receipts":[]} {}""",
                "floating format" to """{"format":1.0,"receipts":[]}""",
                "overflow format" to """{"format":4294967297,"receipts":[]}""",
                "null receipts" to """{"format":1,"receipts":null}""",
                "duplicate client" to """{"format":1,"receipts":[$receipt,$receipt]}""",
                "numeric identity" to """{"format":1,"receipts":[${receipt.replace("\"device\"", "1")}]}""",
                "uppercase digest" to """{"format":1,"receipts":[${receipt.replace("ab".repeat(32), "AB".repeat(32))}]}""",
                "missing digest" to """{"format":1,"receipts":[{"clientId":"device","importId":"import","sourceDigest":"${"ab".repeat(32)}"}]}"""
            ).map { Arguments.of(it.first, it.second) }.stream()
        }

        @JvmStatic
        fun invalidProfiles(): Stream<Arguments> = listOf(
            "missing discovery" to "{}",
            "multicast" to """{"discoverySpi":{"type":"MULTICAST","ipAddresses":["127.0.0.1:47500"]}}""",
            "numeric address" to """{"discoverySpi":{"type":"VM","ipAddresses":[47500]}}""",
            "zero port" to """{"discoverySpi":{"type":"VM","ipAddresses":["127.0.0.1:0"]}}""",
            "port range" to """{"discoverySpi":{"type":"VM","ipAddresses":["127.0.0.1:47500..47509"]}}""",
            "wildcard" to """{"discoverySpi":{"type":"VM","ipAddresses":["*:47500"]}}""",
            "native auth" to """{"authenticationEnabled":true,"discoverySpi":{"type":"VM","ipAddresses":["127.0.0.1:47500"]}}"""
        ).map { Arguments.of(it.first, it.second) }.stream()
    }
}
