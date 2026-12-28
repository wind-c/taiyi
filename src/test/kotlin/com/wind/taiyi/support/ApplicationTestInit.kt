package com.wind.taiyi.support

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.ClientStorage
import com.wind.taiyi.storage.OwnedSubscriptionStorage
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean

/** Each caller owns a real session repository until its Vert.x deployments have drained. */
object ApplicationTestInit {
    fun ensureInitialized(
        config: JsonObject,
        workDirectory: Path,
        nodeId: String = "application-test-node"
    ): Fixture {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousManager = runCatching { Application.clientManager }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousKeys = runCatching { Application.shardKeyGenerator }.getOrNull()
        val previousCluster = Application.isCluster
        val previousSharding = Application.isSharding
        val previousMetrics = Application.metricsCollector
        val store = OwnedSessionTestStore(nodeId, workDirectory)
        try {
            // The unrelated stores retain their route-test mocks. Session identity and
            // mutation use the same transactional implementation as the broker.
            val storage = mock<StorageManager>(defaultAnswer = org.mockito.Mockito.RETURNS_DEEP_STUBS)
            whenever(storage.ownedSessionStorage).thenReturn(store.owned)
            whenever(storage.nodeBootId).thenReturn(store.nodeBootId)
            whenever(storage.subscriptionStorage).thenReturn(OwnedSubscriptionStorage(store.owned))
            whenever(storage.retainedMessageStorage).thenReturn(InMemoryRetainedMessageStorage())
            whenever(storage.clientStorage).thenReturn(object : ClientStorage {
                override fun getClient(clientId: String) = store.owned.getClient(clientId)
                override fun getAllClients() = store.owned.getAllClients()
                override fun saveClient(client: ClientRecord): Boolean = error("Use the current session owner")
                override fun join(clientId: String): Boolean = error("Use the current session owner")
                override fun leave(clientId: String): Boolean = error("Use the current session owner")
            })
            whenever(storage.sessionStorage).thenThrow(UnsupportedOperationException("Use owned sessions"))
            whenever(storage.inflightMessageStorage).thenThrow(UnsupportedOperationException("Use owned inflight"))
            // Prewarm Mockito's lazily created nested stores before concurrent readers.
            storage.loginAuthStorage
            storage.publishAclStorage
            storage.subscribeAclStorage
            storage.ruleStorage
            storage.actionConfigStorage
            storage.connectorConfigStorage

            Application.config = TaiyiConfig.fromJson(config)
            Application.nodeId = nodeId
            Application.storageManager = storage
            Application.clientManager = ClientManager(Application.config.mqtt)
            Application.subTreeManager = SubscriptionTreeManager(storage)
            Application.handlerRegistry = HandlerRegistry()
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.isCluster = false
            Application.isSharding = false
            Application.metricsCollector = null
            return Fixture(store) {
                previousConfig?.let { Application.config = it }
                previousNode?.let { Application.nodeId = it }
                previousStorage?.let { Application.storageManager = it }
                previousManager?.let { Application.clientManager = it }
                previousTree?.let { Application.subTreeManager = it }
                previousHandlers?.let { Application.handlerRegistry = it }
                previousKeys?.let { Application.shardKeyGenerator = it }
                Application.isCluster = previousCluster
                Application.isSharding = previousSharding
                Application.metricsCollector = previousMetrics
            }
        } catch (failure: Throwable) {
            runCatching { store.close() }.onFailure { failure.addSuppressed(it) }
            throw failure
        }
    }

    class Fixture internal constructor(
        val sessions: OwnedSessionTestStore,
        private val restoreApplication: () -> Unit
    ) : AutoCloseable {
        private val closed = AtomicBoolean(false)

        /** Keep Ignite available until Main/Connection final persistence has completed. */
        suspend fun closeAfter(vertx: Vertx): Unit = withContext(NonCancellable) {
            try {
                vertx.close().coAwait()
            } finally {
                runInterruptible(Dispatchers.IO) { close() }
            }
        }

        override fun close() {
            if (!closed.compareAndSet(false, true)) return
            try {
                sessions.close()
            } finally {
                restoreApplication()
            }
        }
    }
}
