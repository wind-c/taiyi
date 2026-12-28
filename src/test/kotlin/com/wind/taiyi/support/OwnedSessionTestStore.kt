package com.wind.taiyi.support

import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION
import com.wind.taiyi.storage.ConnectedSession
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.OwnedSubscriptionStorage
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteOwnedSessionStorage
import com.wind.taiyi.storage.ignite.IgniteRetainedMessageStorage
import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.storage.ignite.SESSION_HEADER_UID_ATTRIBUTE
import com.wind.taiyi.storage.ignite.sessionHeaderSerialVersionUid
import io.mockk.every
import io.mockk.mockk
import io.mockk.clearMocks
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.BinaryConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.mockito.Mockito
import org.mockito.kotlin.spy
import java.net.ServerSocket
import java.nio.file.Path
import java.util.UUID

/** Real transactional storage for lifecycle tests; only the unrelated manager services are mocked. */
class OwnedSessionTestStore(
    private val nodeId: String,
    workDirectory: Path,
    binaryConfiguration: BinaryConfiguration? = null,
    maxOutboundBytesPerSession: Long = DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION
) : AutoCloseable {
    private val ignite = Ignition.start(IgniteConfiguration().apply {
        this.binaryConfiguration = binaryConfiguration
        igniteInstanceName = "owned-lifecycle-${UUID.randomUUID()}"
        consistentId = this@OwnedSessionTestStore.nodeId
        userAttributes = mapOf(
            LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION,
            SESSION_HEADER_UID_ATTRIBUTE to sessionHeaderSerialVersionUid
        )
        localHost = "127.0.0.1"
        this.workDirectory = workDirectory.toString()
        gridLogger = Slf4jLogger()
        failureHandler = StopNodeFailureHandler()
        metricsLogFrequency = 0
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
        clientConnectorConfiguration = null
        connectorConfiguration = null
        discoverySpi = TcpDiscoverySpi().setLocalPort(freePort()).setLocalPortRange(0)
            .setIpFinder(TcpDiscoveryVmIpFinder(true))
        communicationSpi = TcpCommunicationSpi().setSelectorsCount(1).setLocalPort(freePort()).setLocalPortRange(0)
        dataStorageConfiguration = DataStorageConfiguration().setDefaultDataRegionConfiguration(
            DataRegionConfiguration().setInitialSize(32L * 1024 * 1024).setMaxSize(128L * 1024 * 1024))
    })
    val nodeBootId: UUID = ignite.cluster().localNode().id()
    val owned: IgniteOwnedSessionStorage
    val storage: StorageManager

    init {
        var nativeSpy: IgniteOwnedSessionStorage? = null
        var managerMock: StorageManager? = null
        try {
            owned = spy(IgniteOwnedSessionStorage(
                ignite, cache(IgniteOwnedSessionStorage.HEADER_CACHE_NAME),
                cache(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME),
                cache(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME),
                cache(IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME),
                cache(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME),
                maxOutboundBytesPerSession = maxOutboundBytesPerSession
            )).also { nativeSpy = it }
            val retained = IgniteRetainedMessageStorage(ignite, cache(CacheName.RETAINED_MESSAGES))
            storage = mockk<StorageManager>(relaxed = true).also {
                managerMock = it
                every { it.ownedSessionStorage } returns owned
                every { it.nodeBootId } returns nodeBootId
                every { it.subscriptionStorage } returns OwnedSubscriptionStorage(owned)
                every { it.retainedMessageStorage } returns retained
                every { it.sessionStorage } throws UnsupportedOperationException("Use owned sessions")
                every { it.inflightMessageStorage } throws UnsupportedOperationException("Use owned inflight")
            }
        } catch (failure: Throwable) {
            listOf<() -> Unit>(
                { ignite.close() },
                { managerMock?.let { clearMocks(it) } },
                { nativeSpy?.let { Mockito.framework().clearInlineMock(it) } }
            ).forEach { close ->
                runCatching(close).onFailure { if (it !== failure) failure.addSuppressed(it) }
            }
            throw failure
        }
    }

    fun activate(client: MqttClient): ConnectedSession =
        owned.activate(owned.beginConnect(client.connectRequest(nodeId, nodeBootId))).also {
            client.bindSessionOwner(it.owner, owned)
        }

    /** Inspect a completed disconnection by performing the same public restore as a new connection. */
    fun restore(clientId: String, clean: Boolean = false): ConnectedSession = owned.activate(owned.beginConnect(
        SessionConnectRequest(clientId, nodeId, nodeBootId, UUID.randomUUID().toString(),
            4, clean, if (clean) 0L else 0xFFFFFFFFL)
    ))

    override fun close() {
        var failure: Throwable? = null
        // Release only this fixture after its Vert.x work and assertions have finished.
        // A concrete MockK spy retains its native cache fields through the global dispatcher.
        listOf<() -> Unit>(
            { ignite.close() },
            { clearMocks(storage) },
            { Mockito.framework().clearInlineMock(owned) }
        ).forEach { close ->
            runCatching(close).onFailure { next ->
                if (failure == null) failure = next else if (failure !== next) failure?.addSuppressed(next)
            }
        }
        failure?.let { throw it }
    }

    private fun cache(name: String) = CacheConfig.fromJson(JsonObject()
        .put("name", name).put("cacheMode", "PARTITIONED").put("backups", 0)
        .put("atomicityMode", "TRANSACTIONAL").put("writeSynchronizationMode", "FULL_SYNC"))

    private companion object {
        fun freePort(): Int = ServerSocket(0).use { it.localPort }
    }
}
