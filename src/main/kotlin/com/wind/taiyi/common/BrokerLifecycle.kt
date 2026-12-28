package com.wind.taiyi.common

import com.wind.taiyi.observability.ObservabilityHandle
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.drainBlockingTasks
import com.wind.taiyi.verticles.MainVerticle
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import java.util.concurrent.atomic.AtomicBoolean

/** Sole owner of shutdown, including a Main deployment that may still be starting. */
class BrokerLifecycle(
    private val vertx: Vertx,
    private val storage: StorageManager,
    private val mainDeployment: Future<String>? = null,
    private val observability: ObservabilityHandle? = null
) {
    private val started = AtomicBoolean(false)
    private val finished = CompletableDeferred<Unit>()

    suspend fun shutdown() {
        val caller = Vertx.currentContext()
        check(caller?.owner() !== vertx) {
            "Broker shutdown must be awaited by its external lifecycle owner"
        }
        // The continuation must survive closing this Vert.x event loop and its worker pools.
        withContext(Dispatchers.Default + NonCancellable) {
            if (started.compareAndSet(false, true)) {
                val failures = mutableListOf<Throwable>()
                suspend fun finish(action: suspend () -> Unit) {
                    runCatching { action() }.onFailure { failures.add(it) }
                }
                finish {
                    mainDeployment?.coAwait()?.let { id ->
                        if (id in vertx.deploymentIDs()) {
                            vertx.eventBus().request<Void>(MainVerticle.SHUTDOWN_ADDRESS, JsonObject(),
                                DeliveryOptions().setLocalOnly(true).setSendTimeout(Long.MAX_VALUE)).coAwait()
                        }
                    }
                }
                // Direct deployments (without a Main owner) also need admission for final writes.
                vertx.deploymentIDs().toList().forEach { id ->
                    finish { if (id in vertx.deploymentIDs()) vertx.undeploy(id).coAwait() }
                }
                finish { withContext(Dispatchers.IO) { storage.stopAsyncListeners() } }
                finish { observability?.closeServers(vertx) }
                finish { vertx.drainBlockingTasks() }
                // The cluster manager still needs externally owned Ignite during leave().
                finish { vertx.close().coAwait() }
                finish { withContext(Dispatchers.IO) { storage.shutdown() } }
                finish { withContext(Dispatchers.IO) { observability?.shutdown() } }
                if (failures.isEmpty()) finished.complete(Unit)
                else finished.completeExceptionally(
                    IllegalStateException("Broker shutdown failed", failures.first()).apply {
                        failures.drop(1).forEach { addSuppressed(it) }
                    }
                )
            }
            finished.await()
        }
    }
}
