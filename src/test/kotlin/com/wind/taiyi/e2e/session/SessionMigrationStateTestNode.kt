package com.wind.taiyi.e2e.session

import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.storage.ignite.SessionMigrationPhase
import com.wind.taiyi.storage.ignite.SessionMigrationPlan
import com.wind.taiyi.storage.ignite.SessionMigrationStateStore
import com.wind.taiyi.storage.ignite.SessionMigrationVerification
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import java.nio.file.Path

/** Child JVM fixture: the only stopped method is a real transaction's commit boundary. */
object SessionMigrationStateTestNode {
    enum class KillPoint(val recoveredPhase: SessionMigrationPhase?) {
        BEFORE_BEGIN_COMMIT(null),
        AFTER_BEGIN_COMMIT(SessionMigrationPhase.PREPARING),
        BEFORE_COMPLETE_COMMIT(SessionMigrationPhase.PREPARING),
        AFTER_COMPLETE_COMMIT(SessionMigrationPhase.COMPLETE)
    }

    @JvmStatic
    fun main(args: Array<String>) {
        require(args.size == 6) { "Expected mode, kill point, directory, nonce and two ports" }
        val mode = args[0]
        require(mode == "write" || mode == "recover")
        val point = KillPoint.valueOf(args[1])
        val directory = Path.of(args[2])
        val nonce = args[3]
        val configuration = SessionProcessTestSupport.configuration(
            directory.resolve("ignite-work"), args[4].toInt(), args[5].toInt(), "migration-state-process")
        val plan = plan()
        val result = Ignition.start(configuration).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            if (mode == "write") {
                SessionProcessTestSupport.disableCheckpoints(ignite)
                val commitGate = { SessionProcessTestSupport.awaitKill(directory, point.name, nonce) }
                when (point) {
                    KillPoint.BEFORE_BEGIN_COMMIT ->
                        SessionMigrationStateStore.begin(SessionProcessTestSupport.atCommit(ignite, before = commitGate), plan)
                    KillPoint.AFTER_BEGIN_COMMIT -> {
                        SessionMigrationStateStore.begin(ignite, plan)
                        SessionProcessTestSupport.awaitKill(directory, point.name, nonce)
                    }
                    KillPoint.BEFORE_COMPLETE_COMMIT -> {
                        SessionMigrationStateStore.begin(ignite, plan)
                        SessionMigrationStateStore.complete(
                            SessionProcessTestSupport.atCommit(ignite, before = commitGate), plan, verification(plan))
                    }
                    KillPoint.AFTER_COMPLETE_COMMIT -> {
                        SessionMigrationStateStore.begin(ignite, plan)
                        SessionMigrationStateStore.complete(ignite, plan, verification(plan))
                        SessionProcessTestSupport.awaitKill(directory, point.name, nonce)
                    }
                }
                error("Writer must be killed while its gate is held")
            }

            val restored = SessionMigrationStateStore.read(ignite, plan.migrationId)
            check(restored?.phase == point.recoveredPhase) {
                "Expected ${point.recoveredPhase}, recovered $restored after $point"
            }
            check(restored == null || restored.plan == plan) { "Recovered migration binding changed" }
            val ready = if (point.recoveredPhase == SessionMigrationPhase.PREPARING) {
                val failure = runCatching { LegacySessionMigrationGuard.requireReady(ignite) }.exceptionOrNull()
                check(failure is IllegalStateException && failure.message.orEmpty().contains("PREPARING")) {
                    "Recovered PREPARING must block startup: $failure"
                }
                false
            } else {
                LegacySessionMigrationGuard.requireReady(ignite)
                true
            }
            JsonObject().put("pid", ProcessHandle.current().pid()).put("nonce", nonce)
                .put("point", point.name).put("phase", restored?.phase?.name)
                .put("plan", restored?.plan?.let(::planJson)).put("ready", ready)
                .put("walMode", configuration.dataStorageConfiguration.walMode.name)
        }
        // A success report is published only after recovery and physical node close both succeed.
        SessionProcessTestSupport.publish(directory.resolve("recovered.json"), result)
    }

    fun plan() = SessionMigrationPlan("migration-process-wal", "a".repeat(64), "b".repeat(64),
        "synthetic-control-plane", "c".repeat(64), 2, "d".repeat(64), "e".repeat(64), "f".repeat(64))

    fun planJson(plan: SessionMigrationPlan) = JsonObject().put("migrationId", plan.migrationId)
        .put("archiveSha256", plan.archiveSha256).put("sourceDigest", plan.sourceDigest)
        .put("schemaId", plan.schemaId).put("policyDigest", plan.policyDigest)
        .put("expectedClientCount", plan.expectedClientCount).put("expectedClientDigest", plan.expectedClientDigest)
        .put("receiptDigest", plan.receiptDigest).put("inventoryDigest", plan.inventoryDigest)

    private fun verification(plan: SessionMigrationPlan) = SessionMigrationVerification(true, plan.expectedClientCount,
        plan.expectedClientDigest, plan.receiptDigest, plan.inventoryDigest)
}
