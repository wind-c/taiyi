package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.ignite.IgniteRetainedMessageStorage
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteCluster
import org.apache.ignite.cache.query.Query
import org.apache.ignite.cache.query.QueryCursor
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.lang.IgniteClosure
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import javax.cache.processor.EntryProcessor

class IgniteRetainedMaintenanceTest : AbstractIgniteTest() {
    private val clock = RetainedMaintenanceClock()
    private lateinit var storage: IgniteRetainedMessageStorage

    override fun getTestSuffix(): String = "retained-maintenance"

    override fun afterStart() {
        storage = IgniteRetainedMessageStorage(ignite, cacheConfig(), clock)
    }

    @Test
    fun `maintenance physically removes expired retained data without a replay read and preserves permanent data`() {
        storage.saveRetainedMessage("expiry/unread", message("expiry/unread", 1))
        storage.saveRetainedMessage("expiry/permanent", message("expiry/permanent"))
        clock.nowMillis = 12_000L

        val result = storage.openMaintenance().use { it.step(2) }

        assertFalse(storage.removeRetainedMessage("expiry/unread"),
            "The maintenance step must already have physically removed the unread expired record")
        assertNotNull(storage.getRetainedMessage("expiry/permanent"))
        assertEquals(2, result.scanned)
        assertEquals(1, result.removed)
        assertEquals(0, result.failedRecords)
        assertFalse(result.scanIncomplete)
    }

    @Test
    fun `one row budgets count live and expired records while one cursor completes the pass and empty scans terminate`() {
        val permanent = "bounded/permanent"
        val future = "bounded/future"
        val unsigned = "bounded/unsigned"
        val expired = setOf("bounded/expired-a", "bounded/expired-b")
        storage.saveRetainedMessage(permanent, message(permanent))
        storage.saveRetainedMessage(future, message(future, 100))
        storage.saveRetainedMessage(unsigned, message(unsigned, -1))
        expired.forEach { storage.saveRetainedMessage(it, message(it, 1)) }
        clock.nowMillis = 12_000L

        RetainedQueryProbe().use { probe ->
            observedStorage(probe).openMaintenance().use { maintenance ->
                var removed = 0
                repeat(5) { index ->
                    val before = probe.visitedRows
                    val result = maintenance.step(1)
                    assertEquals(1, result.scanned)
                    assertEquals(1, probe.visitedRows - before,
                        "A step must consume one actual native row, including live records")
                    assertTrue(result.removed in 0..1)
                    assertEquals(0, result.failedRecords)
                    assertEquals(index < 4, result.scanIncomplete)
                    removed += result.removed
                }
                assertEquals(2, removed)
                assertEquals(5, probe.visitedRows)
                assertEquals(2, probe.invokedKeys.size,
                    "Only the two expired candidates may enter a native mutation; all three live rows still consume scan allowance")
                assertEquals(expired, probe.invokedKeys.toSet())
                assertEquals(1, probe.openedCursorCount, "Batch boundaries must resume the original cursor")
                assertEquals(1, probe.closedCursorCount)
                assertEquals(0, probe.liveCursorCount)
                expired.forEach { assertFalse(storage.removeRetainedMessage(it), "Expired data was physically removed") }
                assertTrue(storage.removeRetainedMessage(permanent))
                assertTrue(storage.removeRetainedMessage(future))
                assertTrue(storage.removeRetainedMessage(unsigned))

                val empty = maintenance.step(1)
                assertEquals(0, empty.scanned)
                assertEquals(0, empty.removed)
                assertEquals(0, empty.failedRecords)
                assertFalse(empty.scanIncomplete, "An empty pass must end rather than reopen within the same step")
                assertEquals(2, probe.openedCursorCount)
                assertEquals(2, probe.closedCursorCount)
                assertEquals(0, probe.liveCursorCount)
                assertEquals(0, probe.materializedPasses)
            }
        }
    }

    @Test
    fun `native expiry invocation rechecks a fresh same topic replacement after scanning the old key`() {
        val topic = "race/replaced"
        storage.saveRetainedMessage(topic, message(topic, 1))
        clock.nowMillis = 12_000L

        RetainedQueryProbe().use { probe ->
            var replaced = false
            probe.beforeInvoke = { key ->
                if (key == topic && !replaced) {
                    replaced = true
                    storage.saveRetainedMessage(topic, message(topic, payload = "replacement"))
                }
            }
            val result = observedStorage(probe).openMaintenance().use { it.step(1) }

            assertTrue(replaced)
            assertEquals(1, probe.visitedRows)
            assertEquals(listOf(topic), probe.invokedKeys)
            assertEquals(1, result.scanned)
            assertEquals(0, result.removed)
            assertEquals(0, result.failedRecords)
            assertFalse(result.scanIncomplete)
            assertEquals("replacement", requireNotNull(storage.getRetainedMessage(topic)).message.payload().toString())
            assertEquals(0, probe.liveCursorCount)
        }
    }

    @Test
    fun `a persistently failing native entry consumes its allowance without starving later expired records`() {
        val topics = setOf("poison/a", "poison/b", "poison/c")
        topics.forEach { storage.saveRetainedMessage(it, message(it, 1)) }
        clock.nowMillis = 12_000L

        RetainedQueryProbe().use { probe ->
            var poison: Any? = null
            probe.beforeInvoke = { key ->
                if (poison == null) poison = key
                if (key == poison) throw IllegalStateException("The first native key remains unavailable")
            }
            observedStorage(probe).openMaintenance().use { maintenance ->
                repeat(3) { index ->
                    val result = maintenance.step(1)
                    assertEquals(1, result.scanned)
                    assertEquals(if (index == 0) 1 else 0, result.failedRecords)
                    assertEquals(if (index == 0) 0 else 1, result.removed)
                    assertEquals(index < 2, result.scanIncomplete)
                }
                assertEquals(3, probe.visitedRows)
                assertEquals(topics, probe.invokedKeys.toSet())
                assertEquals(3, probe.invokedKeys.distinct().size)
                assertEquals(1, probe.openedCursorCount,
                    "An entry failure must not restart the scan at the same poison record")
                val failedTopic = topics.single { it == poison }
                assertTrue(storage.removeRetainedMessage(failedTopic), "The failed entry must remain physically present")
                (topics - failedTopic).forEach { assertFalse(storage.removeRetainedMessage(it)) }
                assertEquals(0, probe.liveCursorCount)
            }
        }
    }

    @Test
    fun `malformed retained properties consume one row without restarting the native pass or invoking the poison key`() {
        val poison = "malformed/poison"
        val permanent = "malformed/permanent"
        val expired = setOf("malformed/expired-a", "malformed/expired-b")
        storage.saveRetainedMessage(poison, message(poison, 1))
        storage.cache.put(poison, requireNotNull(storage.cache.get(poison)).apply { propertiesJson = "not-json" })
        storage.saveRetainedMessage(permanent, message(permanent))
        expired.forEach { storage.saveRetainedMessage(it, message(it, 1)) }
        assertEquals("not-json", requireNotNull(storage.cache.get(poison)).propertiesJson)
        clock.nowMillis = 12_000L

        RetainedQueryProbe().use { probe ->
            observedStorage(probe).openMaintenance().use { maintenance ->
                var scanned = 0
                var removed = 0
                var failedRecords = 0
                repeat(4) { index ->
                    val before = probe.visitedRows
                    val result = maintenance.step(1)
                    assertEquals(1, result.scanned)
                    assertEquals(1, probe.visitedRows - before)
                    assertTrue(result.removed in 0..1)
                    assertTrue(result.failedRecords in 0..1)
                    assertEquals(index < 3, result.scanIncomplete)
                    scanned += result.scanned
                    removed += result.removed
                    failedRecords += result.failedRecords
                }
                assertEquals(4, scanned)
                assertEquals(2, removed)
                assertEquals(1, failedRecords)
                assertEquals(4, probe.visitedRows)
                assertEquals(2, probe.invokedKeys.size)
                assertEquals(expired, probe.invokedKeys.toSet(),
                    "Malformed properties must fail locally before any native invocation for the poison key")
                assertEquals(1, probe.openedCursorCount,
                    "A malformed row must not restart the native pass")
                assertEquals(1, probe.closedCursorCount)
                assertEquals(0, probe.liveCursorCount)
                assertEquals(0, probe.materializedPasses)
            }
            assertEquals(1, probe.closedCursorCount)
            assertEquals(0, probe.liveCursorCount)
        }
        expired.forEach { assertFalse(storage.removeRetainedMessage(it), "Expired data was physically removed") }
        assertEquals("not-json", requireNotNull(storage.cache.get(poison)).propertiesJson)
        assertTrue(storage.removeRetainedMessage(poison), "The malformed record must remain physically present")
        assertEquals("retained", requireNotNull(storage.getRetainedMessage(permanent)).message.payload().toString())
    }

    @ParameterizedTest(name = "native retained cursor failure {0}")
    @ValueSource(strings = ["query", "iterator", "next", "close"])
    fun `native scan faults retain cursor ownership until retry and topology changes close before reopening`(phase: String) {
        repeat(3) { index -> storage.saveRetainedMessage("fault/$index", message("fault/$index")) }
        RetainedQueryProbe().use { probe ->
            val maintenance = observedStorage(probe).openMaintenance()
            val failure = IllegalStateException("Native retained $phase failure")
            when (phase) {
                "query" -> probe.beforeQuery = { throw failure }
                "iterator" -> probe.beforeIterator = { throw failure }
                "next" -> probe.afterNext = { throw failure }
                "close" -> probe.beforeClose = { throw failure }
            }
            try {
                assertSame(failure, assertThrows(IllegalStateException::class.java) {
                    maintenance.step(if (phase == "close") 3 else 1)
                })
                assertEquals(if (phase == "close") 1 else 0, probe.liveCursorCount)
                if (phase == "close") {
                    val opened = probe.openedCursorCount
                    assertSame(failure, assertThrows(IllegalStateException::class.java) { maintenance.step(1) })
                    assertEquals(opened, probe.openedCursorCount,
                        "A new cursor cannot open while the previous native handle still fails to close")
                    assertEquals(1, probe.liveCursorCount)
                }

                probe.resetFaults()
                val repaired = maintenance.step(1)
                assertEquals(1, repaired.scanned)
                assertEquals(0, repaired.failedRecords)
                assertTrue(repaired.scanIncomplete)
                assertEquals(1, probe.liveCursorCount)

                val opened = probe.openedCursorCount
                val closed = probe.closedCursorCount
                val events = probe.events.size
                probe.topologyOffset++
                assertEquals(1, maintenance.step(1).scanned)
                assertEquals(opened + 1, probe.openedCursorCount)
                assertEquals(closed + 1, probe.closedCursorCount)
                assertEquals(listOf("close", "open"), probe.events.drop(events),
                    "Topology reset must close the old handle before opening its replacement")

                if (phase == "close") {
                    val closeFailure = IllegalStateException("Explicit native close remains unavailable")
                    probe.beforeClose = { throw closeFailure }
                    assertSame(closeFailure, assertThrows(IllegalStateException::class.java) { maintenance.close() })
                    assertEquals(1, probe.liveCursorCount)
                    assertThrows(IllegalStateException::class.java) { maintenance.step(1) }
                    probe.resetFaults()
                    maintenance.close()
                    val completedCloses = probe.closedCursorCount
                    maintenance.close()
                    assertEquals(completedCloses, probe.closedCursorCount)
                    assertEquals(0, probe.liveCursorCount)
                }
            } finally {
                probe.resetFaults()
                maintenance.close()
            }
            assertEquals(0, probe.liveCursorCount)
            assertThrows(IllegalStateException::class.java) { maintenance.step(1) }
        }
    }

    @ParameterizedTest(name = "invalid retained scan budget {0}")
    @ValueSource(ints = [0, -1, 1001])
    fun `invalid scan budgets reject before opening a native query`(budget: Int) {
        RetainedQueryProbe().use { probe ->
            observedStorage(probe).openMaintenance().use { maintenance ->
                assertThrows(IllegalArgumentException::class.java) { maintenance.step(budget) }
                assertEquals(0, probe.openedCursorCount)
                assertEquals(0, probe.liveCursorCount)
                assertEquals(0, probe.visitedRows)
            }
        }
    }

    private fun cacheConfig() = CacheConfig.fromJson(JsonObject()
        .put("name", "RETAINED_MESSAGES").put("cacheMode", "PARTITIONED").put("backups", 0)
        .put("atomicityMode", "TRANSACTIONAL").put("writeSynchronizationMode", "FULL_SYNC"))

    private fun observedStorage(probe: RetainedQueryProbe) =
        IgniteRetainedMessageStorage(observedIgnite(ignite, probe), cacheConfig(), clock)

    private fun message(topic: String, expirySeconds: Int? = null, payload: String = "retained"): MqttPublishMessage =
        MqttPublishMessage.create(-1, MqttQoS.AT_LEAST_ONCE, false, true, topic, Buffer.buffer(payload),
            MqttProperties().apply { expirySeconds?.let { add(MqttProperties.IntegerProperty(0x02, it)) } })

    /** Observe native handles and faults while every successful query and processor stays real. */
    private fun observedIgnite(real: Ignite, probe: RetainedQueryProbe): Ignite = object : Ignite by real {
        private val nativeCluster = real.cluster()
        private val reportedCluster = object : IgniteCluster by nativeCluster {
            override fun topologyVersion(): Long = nativeCluster.topologyVersion() + probe.topologyOffset
        }

        override fun cluster(): IgniteCluster = reportedCluster

        override fun <K, V> getOrCreateCache(cacheCfg: CacheConfiguration<K, V>): IgniteCache<K, V> {
            val nativeCache = real.getOrCreateCache(cacheCfg)
            return object : IgniteCache<K, V> by nativeCache {
                override fun <R> query(qry: Query<R>): QueryCursor<R> {
                    probe.beforeQuery()
                    return observeCursor(nativeCache.query(qry))
                }

                override fun <T, R> query(qry: Query<T>, transformer: IgniteClosure<T, R>): QueryCursor<R> {
                    probe.beforeQuery()
                    return observeCursor(nativeCache.query(qry, transformer))
                }

                override fun <T> invoke(key: K, entryProcessor: EntryProcessor<K, V, T>, vararg arguments: Any?): T {
                    probe.invokedKeys += key
                    probe.beforeInvoke(key)
                    return nativeCache.invoke(key, entryProcessor, *arguments)
                }

                private fun <R> observeCursor(cursor: QueryCursor<R>): QueryCursor<R> {
                    probe.recordOpen(cursor)
                    return object : QueryCursor<R> by cursor {
                        override fun iterator(): MutableIterator<R> {
                            probe.beforeIterator()
                            val iterator = cursor.iterator()
                            return object : MutableIterator<R> by iterator {
                                override fun next(): R = iterator.next().also {
                                    probe.visitedRows++
                                    probe.afterNext()
                                }
                            }
                        }

                        override fun getAll(): MutableList<R> {
                            probe.materializedPasses++
                            error("Maintenance must not materialize the complete native pass")
                        }

                        override fun close() {
                            probe.beforeClose()
                            cursor.close()
                            probe.recordClose(cursor)
                        }
                    }
                }
            }
        }
    }

    private class RetainedQueryProbe : AutoCloseable {
        var beforeQuery: () -> Unit = {}
        var beforeIterator: () -> Unit = {}
        var afterNext: () -> Unit = {}
        var beforeInvoke: (Any?) -> Unit = {}
        var beforeClose: () -> Unit = {}
        var topologyOffset = 0L
        var visitedRows = 0
        val invokedKeys = mutableListOf<Any?>()
        val events = mutableListOf<String>()
        var materializedPasses = 0
        var openedCursorCount = 0
            private set
        var closedCursorCount = 0
            private set
        private val cursors = mutableSetOf<QueryCursor<*>>()
        val liveCursorCount: Int get() = cursors.size

        fun recordOpen(cursor: QueryCursor<*>) {
            check(cursors.add(cursor))
            openedCursorCount++
            events += "open"
        }

        fun recordClose(cursor: QueryCursor<*>) {
            if (cursors.remove(cursor)) {
                closedCursorCount++
                events += "close"
            }
        }

        fun resetFaults() {
            beforeQuery = {}
            beforeIterator = {}
            afterNext = {}
            beforeInvoke = {}
            beforeClose = {}
        }

        override fun close() {
            resetFaults()
            var failure: Throwable? = null
            cursors.toList().forEach { cursor ->
                runCatching { cursor.close(); recordClose(cursor) }.onFailure { next ->
                    val previous = failure
                    if (previous == null) failure = next
                    else if (previous !== next) previous.addSuppressed(next)
                }
            }
            failure?.let { throw it }
        }
    }
}

private class RetainedMaintenanceClock(var nowMillis: Long = 10_000L) : Clock() {
    override fun getZone(): ZoneId = ZoneOffset.UTC
    override fun withZone(zone: ZoneId): Clock = this
    override fun instant(): Instant = Instant.ofEpochMilli(nowMillis)
    override fun millis(): Long = nowMillis
}
