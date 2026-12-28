package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionMaintenance
import com.wind.taiyi.storage.SessionMaintenanceResult
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.storage.SessionWillSpec
import com.wind.taiyi.storage.WillPublicationState
import com.wind.taiyi.support.ApplicationTestInit
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.vertx.core.DeploymentOptions
import io.vertx.core.Handler
import io.vertx.core.Vertx
import io.vertx.core.eventbus.DeliveryContext
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.mockito.kotlin.whenever
import java.net.ServerSocket
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class WillPublicationReadinessTest {
    @TempDir
    lateinit var work: Path

    @Test
    fun `Main does not claim a recovered Will until its rule runtime and ingress are ready`() = runBlocking {
        val config = JsonObject()
            .put("mqtt", JsonObject().put("allowAnonymous", true)
                .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", ServerSocket(0).use { it.localPort }))
                .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", 0)))
            .put("api", JsonObject().put("port", 0)
                .put("jwt", JsonObject().put("secret", "will-readiness-integration-secret")))
            .put("health", JsonObject().put("enabled", false))
            .put("verticles", JsonObject().put("rules", JsonObject().put("instances", 1))
                .put("connection", JsonObject().put("instances", 1))
                .put("api", JsonObject().put("instances", 1)))
        val vertx = Vertx.vertx()
        val fixture = withContext(Dispatchers.IO) {
            ApplicationTestInit.ensureInitialized(config, work, "will-readiness-node")
        }
        val releaseRules = CountDownLatch(1)
        val rulesEntered = CompletableDeferred<Unit>()
        val secondMaintenanceRound = CompletableDeferred<Unit>()
        val rounds = AtomicInteger()
        val ruleEvent = CompletableDeferred<JsonObject>()
        val willCompleted = CompletableDeferred<Unit>()
        val clientId = "recovered-startup-will"
        val interceptor = Handler<DeliveryContext<Any>> { delivery ->
            val message = delivery.message()
            val body = message.body() as? JsonObject
            if (message.address() == EventBusAddress.RULE_ENGINE_EVENT && body?.getString("clientid") == clientId) {
                ruleEvent.complete(body.copy())
            }
            delivery.next()
        }
        var testFailure: Throwable? = null
        try {
            val actual = fixture.sessions.owned
            val observed = object : OwnedSessionStorage by actual {
                override fun completePublication(publication: DurablePublication, completedAtMillis: Long): Boolean =
                    actual.completePublication(publication, completedAtMillis).also { accepted ->
                        if (accepted && publication.sourceOwner.clientId == clientId) willCompleted.complete(Unit)
                    }

                override fun openMaintenance(): SessionMaintenance {
                    val maintenance = actual.openMaintenance()
                    return object : SessionMaintenance by maintenance {
                        override fun step(maxHeaders: Int, maxCleanupEntries: Int, maxChildRecords: Int): SessionMaintenanceResult =
                            maintenance.step(maxHeaders, maxCleanupEntries, maxChildRecords).also {
                                // The second step can only start after the first round's dispatch returned.
                                if (rounds.incrementAndGet() == 2) secondMaintenanceRound.complete(Unit)
                            }
                    }
                }
            }
            whenever(Application.storageManager.ownedSessionStorage).thenReturn(observed)
            whenever(Application.storageManager.ruleStorage.getAllEnabledRules()).thenAnswer {
                rulesEntered.complete(Unit)
                check(releaseRules.await(30, TimeUnit.SECONDS)) { "Test did not release rule restoration" }
                listOf(RuleConfig("startup-will-rule", "Startup Will rule", "SELECT * FROM \"status/startup\"",
                    emptyList(), topicFilter = "status/startup"))
            }
            val session = withContext(Dispatchers.IO) {
                actual.activate(actual.beginConnect(SessionConnectRequest(clientId, "will-readiness-node",
                    fixture.sessions.nodeBootId, UUID.randomUUID().toString(), 4, false, 0xFFFFFFFFL,
                    SessionWillSpec(JsonPublishMessage(0, 0, false, false, "status/startup", byteArrayOf(1)))))).also {
                    actual.disconnect(it.owner, cause = SessionTerminationCause.CONNECTION_LOST)
                    actual.completeDisconnection(it.owner, System.currentTimeMillis())
                }
            }
            val willId = requireNotNull(session.snapshot.willId)
            RuleFactory.cleanupAll()
            vertx.eventBus().addInboundInterceptor(interceptor)

            val starting = vertx.deployVerticle(MainVerticle(), DeploymentOptions().setConfig(config))
            withTimeout(10_000) { rulesEntered.await(); secondMaintenanceRound.await() }
            assertFalse(starting.isComplete, "The real rule restore must still hold Main startup")
            assertEquals(0, RuleFactory.ruleCount, "This is the zero-rule-count startup window")
            val pending = withContext(Dispatchers.IO) { requireNotNull(actual.getWill(session.owner, willId)) }
            assertEquals(WillPublicationState.PENDING, pending.publicationState,
                "A recovered Will must not complete while the broker's rules are still loading")
            assertEquals(0, pending.publicationAttempt, "Startup readiness must guard the durable claim itself")
            assertFalse(ruleEvent.isCompleted)

            releaseRules.countDown()
            withTimeout(20_000) { starting.coAwait() }
            val ready = vertx.eventBus().request<JsonObject>(MainVerticle.READINESS_ADDRESS, JsonObject(),
                DeliveryOptions().setLocalOnly(true).setSendTimeout(1_000)).coAwait().body()
            assertTrue(ready.getBoolean("ready"))
            val event = withTimeout(10_000) { ruleEvent.await() }
            assertEquals("will:$willId", event.getString("publicationId"))
            assertEquals("status/startup", event.getString("topic"))
            withTimeout(10_000) { willCompleted.await() }
            assertEquals(WillPublicationState.COMPLETED,
                withContext(Dispatchers.IO) { actual.getWill(session.owner, willId)?.publicationState })
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            releaseRules.countDown()
            vertx.eventBus().removeInboundInterceptor(interceptor)
            withContext(NonCancellable) {
                val cleanupFailure = runCatching { fixture.closeAfter(vertx) }.exceptionOrNull()
                if (cleanupFailure != null) {
                    val primary = testFailure
                    if (primary != null && primary !== cleanupFailure) primary.addSuppressed(cleanupFailure)
                    else throw cleanupFailure
                }
            }
        }
    }
}
