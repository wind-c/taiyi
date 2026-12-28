package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.IgniteConfig
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path

class IgniteMaintenanceClientConfigurationTest {
    @TempDir
    lateinit var work: Path

    @Test
    fun `maintenance client uses explicit identity and creates no broker caches or listeners`() {
        val source = IgniteConfig.fromJson(JsonObject()
            .put("instanceName", "broker-instance")
            .put("clientMode", false)
            .put("peerClassLoadingEnabled", true)
            .put("discoverySpi", JsonObject().put("type", "VM")
                .put("ipAddresses", JsonArray().add("127.0.0.1:47500"))))

        val actual = IgniteConfigurator.createMaintenanceClientConfiguration(source, "inspector-node", work)

        assertEquals("inspector-node", actual.consistentId)
        assertEquals("taiyi-session-inspect-inspector-node", actual.igniteInstanceName)
        assertEquals(work.toAbsolutePath().toString(), actual.workDirectory)
        assertTrue(actual.isClientMode)
        assertFalse(actual.isPeerClassLoadingEnabled)
        assertTrue(actual.cacheConfiguration.orEmpty().isEmpty())
        assertNull(actual.connectorConfiguration)
        assertNull(actual.clientConnectorConfiguration)
        assertEquals(LegacySessionMigrationGuard.SCHEMA_VERSION, actual.userAttributes?.get(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE))
        assertEquals(30_000L, (actual.discoverySpi as TcpDiscoverySpi).joinTimeout)
        assertFalse(actual.dataStorageConfiguration.defaultDataRegionConfiguration.isPersistenceEnabled)
        assertFalse(source.clientMode)
        assertTrue(source.peerClassLoadingEnabled)
    }

    @ParameterizedTest
    @ValueSource(strings = ["auth", "no-discovery", "multicast", "empty-address", "blank-id"])
    fun `maintenance rejects unsupported or ambiguous connection profiles`(scenario: String) {
        val json = JsonObject().put("discoverySpi", JsonObject().put("type", "VM")
            .put("ipAddresses", JsonArray().add("127.0.0.1:47500")))
        when (scenario) {
            "auth" -> json.put("authenticationEnabled", true)
            "no-discovery" -> json.remove("discoverySpi")
            "multicast" -> json.getJsonObject("discoverySpi").put("type", "MULTICAST")
            "empty-address" -> json.getJsonObject("discoverySpi").put("ipAddresses", JsonArray())
        }

        assertThrows(IllegalArgumentException::class.java) {
            IgniteConfigurator.createMaintenanceClientConfiguration(IgniteConfig.fromJson(json),
                if (scenario == "blank-id") " " else "inspector-node", work)
        }
    }
}
