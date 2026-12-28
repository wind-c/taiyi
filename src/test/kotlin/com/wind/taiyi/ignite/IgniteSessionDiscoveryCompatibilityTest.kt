package com.wind.taiyi.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.config.IgniteConfig
import com.wind.taiyi.storage.ignite.IgniteConfigurator
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import org.apache.ignite.IgniteException
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.net.InetAddress
import java.net.ServerSocket
import java.nio.file.Path
import java.util.UUID

@Timeout(45)
class IgniteSessionDiscoveryCompatibilityTest {
    @TempDir
    lateinit var workDirectory: Path

    @ParameterizedTest(name = "legacy coordinator = {0}")
    @ValueSource(booleans = [true, false])
    fun `mixed session formats fail explicitly during Ignite startup`(legacyCoordinator: Boolean) {
        val (coordinatorConfig, candidateConfig) = nodeConfigurations(legacyCoordinator)

        Ignition.start(coordinatorConfig).use { coordinator ->
            val failure = assertThrows(IgniteException::class.java) {
                Ignition.start(candidateConfig).use { }
            }
            assertTrue(generateSequence<Throwable>(failure) { it.cause }
                .any { it.message?.contains("Incompatible Session discovery") == true }) {
                failure.stackTraceToString()
            }
            assertEquals(1, coordinator.cluster().nodes().size)
        }
    }

    @Test
    fun `matching session formats join the same Ignite topology`() {
        val (coordinatorConfig, candidateConfig) = nodeConfigurations()

        Ignition.start(coordinatorConfig).use { coordinator ->
            Ignition.start(candidateConfig).use { candidate ->
                val expectedMembers = setOf(coordinatorConfig.consistentId, candidateConfig.consistentId)
                assertEquals(expectedMembers, coordinator.cluster().nodes().map { it.consistentId() }.toSet())
                assertEquals(expectedMembers, candidate.cluster().nodes().map { it.consistentId() }.toSet())
            }
        }
    }

    private fun nodeConfigurations(legacyCoordinator: Boolean? = null): Pair<IgniteConfiguration, IgniteConfiguration> {
        val ports = reservePorts()
        val prefix = "session-discovery-${UUID.randomUUID()}"
        val previousNodeId = runCatching { Application.nodeId }.getOrNull()
        return try {
            nodeConfiguration("$prefix-a", ports[0], ports[2], ports.take(2), legacyCoordinator == true) to
                nodeConfiguration("$prefix-b", ports[1], ports[3], ports.take(2), legacyCoordinator == false)
        } finally {
            previousNodeId?.let { Application.nodeId = it }
        }
    }

    private fun nodeConfiguration(
        nodeId: String,
        discoveryPort: Int,
        communicationPort: Int,
        seedPorts: List<Int>,
        legacy: Boolean
    ): IgniteConfiguration {
        Application.nodeId = nodeId
        val config = JsonObject()
            .put("instanceName", nodeId)
            .put("metricsLogFrequency", 0L)
            .put("peerClassLoadingEnabled", false)
            .put("discoverySpi", JsonObject().put("type", "VM")
                .put("ipAddresses", JsonArray(seedPorts.map { "$LOOPBACK:$it" })))
            .put("dataStorageConfiguration", JsonObject().put("defaultDataRegionConfiguration", JsonObject()
                .put("initialSize", 32L * 1024 * 1024)
                .put("maxSize", 128L * 1024 * 1024)
                .put("persistenceEnabled", false)
                .put("metricsEnabled", false)))
        return IgniteConfigurator.createConfiguration(IgniteConfig.fromJson(config)).apply {
            localHost = LOOPBACK
            workDirectory = this@IgniteSessionDiscoveryCompatibilityTest.workDirectory.resolve(nodeId).toString()
            clientConnectorConfiguration = null
            publicThreadPoolSize = 2
            systemThreadPoolSize = 2
            queryThreadPoolSize = 2
            stripedPoolSize = 2
            serviceThreadPoolSize = 2
            dataStreamerThreadPoolSize = 2
            asyncCallbackPoolSize = 2
            setUtilityCachePoolSize(2)
            managementThreadPoolSize = 2
            rebalanceThreadPoolSize = 1
            if (legacy) {
                discoverySpi = TcpDiscoverySpi().setIpFinder((discoverySpi as TcpDiscoverySpi).ipFinder)
                userAttributes = userAttributes - "taiyi.session-header-uid"
            }
            (discoverySpi as TcpDiscoverySpi).setLocalAddress(LOOPBACK)
                .setLocalPort(discoveryPort).setLocalPortRange(0).setJoinTimeout(8_000)
            (communicationSpi as TcpCommunicationSpi).setLocalPort(communicationPort).setLocalPortRange(0)
        }
    }

    private fun reservePorts(): List<Int> {
        val sockets = mutableListOf<ServerSocket>()
        val address = InetAddress.getByName(LOOPBACK)
        return try {
            repeat(4) { sockets += ServerSocket(0, 1, address) }
            sockets.map { it.localPort }
        } finally {
            sockets.forEach { it.close() }
        }
    }

    private companion object {
        const val LOOPBACK = "127.0.0.1"
    }
}
