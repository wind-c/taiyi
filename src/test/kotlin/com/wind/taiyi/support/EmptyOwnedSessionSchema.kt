package com.wind.taiyi.support

import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import io.mockk.every
import io.mockk.mockk
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteCluster
import org.apache.ignite.IgniteTransactions
import org.apache.ignite.cache.query.Query
import org.apache.ignite.cache.query.QueryCursor
import org.apache.ignite.cache.query.ScanQuery
import org.apache.ignite.cluster.ClusterNode
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.transactions.Transaction
import org.apache.ignite.transactions.TransactionConcurrency
import org.apache.ignite.transactions.TransactionIsolation
import java.util.UUID
import javax.cache.Cache

/** Explicit V2 member with absent legacy data and migration state for unrelated native cache tests. */
fun Ignite.prepareEmptyOwnedSessionSchema() {
    val member = mockk<ClusterNode>()
    val cluster = mockk<IgniteCluster>()
    every { member.attribute<Any>(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE) } returns LegacySessionMigrationGuard.SCHEMA_VERSION
    every { member.id() } returns UUID.randomUUID()
    every { member.consistentId() } returns "native-cache-test"
    every { cluster.nodes() } returns listOf(member)
    every { cluster.localNode() } returns member
    every { cluster.state() } returns ClusterState.ACTIVE
    every { cluster.topologyVersion() } returns 1L
    every { this@prepareEmptyOwnedSessionSchema.cluster() } returns cluster
    every { this@prepareEmptyOwnedSessionSchema.configuration() } returns IgniteConfiguration()
    every { this@prepareEmptyOwnedSessionSchema.cacheNames() } returns emptyList()
    every {
        this@prepareEmptyOwnedSessionSchema.getOrCreateCaches(any<Collection<CacheConfiguration<Any, Any>>>())
    } answers {
        firstArg<Collection<CacheConfiguration<Any, Any>>>().map { cfg ->
            this@prepareEmptyOwnedSessionSchema.getOrCreateCache(cfg)
        }
    }
    val transactions = mockk<IgniteTransactions>()
    val transaction = mockk<Transaction>()
    every { this@prepareEmptyOwnedSessionSchema.transactions() } returns transactions
    every {
        transactions.txStart(any<TransactionConcurrency>(), any<TransactionIsolation>(), any(), any())
    } returns transaction
    every { transaction.commit() } returns Unit
    every { transaction.close() } returns Unit
    listOf(CacheName.SESSIONS, CacheName.SUBSCRIPTIONS, CacheName.INFLIGHT_MESSAGES, CacheName.CLIENTS,
        CacheName.SESSION_MIGRATION_V2, CacheName.SESSION_WILLS_V2, CacheName.RETAINED_MESSAGES,
        CacheName.LOGIN_AUTH).forEach { name ->
        every { this@prepareEmptyOwnedSessionSchema.cache<Any, Any>(name) } returns null
    }
}

/** Supplies empty header, legacy-inflight and publication inventories without replacing the fixture's native cache factory. */
fun IgniteCache<Any, Any>.prepareEmptyOwnedSessionHeaderScan(cacheName: String) {
    if (cacheName != CacheName.SESSION_HEADERS_V2 && cacheName != CacheName.SESSION_INFLIGHT_V2 &&
        cacheName != CacheName.PUBLICATIONS_V1) return
    every {
        this@prepareEmptyOwnedSessionHeaderScan.query(
            match<Query<Cache.Entry<Any, Any>>> { it is ScanQuery<*, *> }
        )
    } answers {
        mockk<QueryCursor<Cache.Entry<Any, Any>>>().also { cursor ->
            every { cursor.iterator() } answers { mutableListOf<Cache.Entry<Any, Any>>().iterator() }
            every { cursor.close() } returns Unit
        }
    }
}
