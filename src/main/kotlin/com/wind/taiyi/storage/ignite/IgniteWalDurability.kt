package com.wind.taiyi.storage.ignite

import org.apache.ignite.Ignite
import org.apache.ignite.configuration.WALMode
import org.apache.ignite.internal.IgniteEx

/**
 * Forces all records currently accepted by Ignite's WAL writer to the WAL device.
 *
 * Ignite's transaction commit acknowledgement is not the same durability boundary as
 * [org.apache.ignite.configuration.WALMode.LOG_ONLY]. Maintenance operations that report
 * success before a process can be killed must cross this boundary explicitly.
 */
internal object IgniteWalDurability {
    fun flush(ignite: Ignite) {
        // Unit and in-memory deployments deliberately have no durable WAL. Their
        // transaction boundary is already the strongest available guarantee.
        val storage = ignite.configuration().dataStorageConfiguration ?: return
        if (storage.defaultDataRegionConfiguration?.isPersistenceEnabled != true) return
        check(storage.walMode != WALMode.NONE) {
            "Persistent WAL durability requires WAL mode LOG_ONLY or FSYNC"
        }
        val igniteEx = ignite as? IgniteEx
            ?: error("A persistent IgniteEx instance is required for WAL durability")
        val wal = igniteEx.context().cache().context<Any, Any>().wal()
            ?: error("Persistent WAL is unavailable")
        wal.flush(null, true)
    }
}
