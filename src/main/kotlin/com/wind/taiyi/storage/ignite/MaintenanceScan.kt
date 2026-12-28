package com.wind.taiyi.storage.ignite

import org.apache.ignite.cache.query.QueryCursor

/** Owns at most one native cursor and resumes it across steps without materializing the pass. */
internal class MaintenanceScan<T>(private val open: () -> QueryCursor<T>) : AutoCloseable {
    private var cursor: QueryCursor<T>? = null
    private var iterator: Iterator<T>? = null

    fun nextOrNull(): T? {
        if (cursor == null) {
            val opened = open()
            cursor = opened
            iterator = opened.iterator()
        }
        val current = requireNotNull(iterator)
        if (!current.hasNext()) {
            close()
            return null
        }
        return current.next()
    }

    fun finishPassIfExhausted(): Boolean {
        val exhausted = iterator?.hasNext() == false
        if (exhausted) close()
        return exhausted
    }

    override fun close() {
        // Keep the handle if native close fails so the next reset/close can retry it.
        cursor?.close()
        cursor = null
        iterator = null
    }
}
