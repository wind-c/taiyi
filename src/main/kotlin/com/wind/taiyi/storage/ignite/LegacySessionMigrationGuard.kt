package com.wind.taiyi.storage.ignite

import com.wind.taiyi.storage.CacheName
import org.apache.ignite.Ignite
import org.apache.ignite.cache.CachePeekMode

/** V2 starts only after all legacy writers have stopped and their data has been migrated explicitly. */
object LegacySessionMigrationGuard {
    const val SCHEMA_ATTRIBUTE = "taiyi.session-schema"
    const val SCHEMA_VERSION = 8

    fun requireReady(ignite: Ignite) {
        requireCompatibleMembers(ignite)
        // A persisted PREPARING migration remains a startup barrier even if a
        // legacy writer has since emptied its source caches. The maintenance
        // tool must publish COMPLETE after full verify and physical inventory.
        SessionMigrationStateStore.requireNoPreparing(ignite)
        val legacy = listOf(CacheName.SESSIONS, CacheName.SUBSCRIPTIONS, CacheName.INFLIGHT_MESSAGES,
            CacheName.CLIENTS, CacheName.SESSION_WILLS_V2)
        val nonempty = legacy.filter { name ->
            val cache = ignite.cache<Any, Any>(name)
            cache != null && cache.withKeepBinary<Any, Any>().sizeLong(CachePeekMode.PRIMARY) > 0
        }
        check(nonempty.isEmpty()) {
            "Legacy Session migration is required for non-empty caches ${nonempty.joinToString()}. " +
                "Stop all legacy writers and explicitly migrate their data before activating V2; " +
                "protocol versions, expiry units and close times cannot be inferred. No records were changed."
        }
    }

    fun requireCompatibleMembers(ignite: Ignite) {
        val incompatible = ignite.cluster().nodes().filter {
            it.attribute<Any>(SCHEMA_ATTRIBUTE) != SCHEMA_VERSION
        }
        check(incompatible.isEmpty()) {
            "Incompatible Session writers: " + incompatible.joinToString { node ->
                "node=${node.consistentId()}, boot=${node.id()}, schema=${node.attribute<Any>(SCHEMA_ATTRIBUTE) ?: "missing"}"
            } + ". Stop all legacy writers before migration; mixed-version rolling operation is unsupported."
        }
    }
}
