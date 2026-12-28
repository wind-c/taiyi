package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.support.prepareEmptyOwnedSessionHeaderScan
import com.wind.taiyi.support.prepareEmptyOwnedSessionSchema
import com.wind.taiyi.Application
import com.wind.taiyi.common.BrokerLifecycle
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteLock
import org.apache.ignite.cache.query.ContinuousQuery
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.QueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import javax.cache.Cache
import javax.cache.event.CacheEntryEvent
import javax.cache.event.EventType

class RuleListenerShutdownFailureTest {
    @ParameterizedTest // 真实规则 owner 的 CQ 关闭失败后仍排空回调、释放其他注册并贯通 Broker/Ignite 清理。
    @ValueSource(booleans = [false, true])
    fun `broker drains failed rule listeners and still closes Ignite`(igniteCloseFails: Boolean) = runBlocking {
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val ignite = mockk<Ignite>()
        val queries = mutableMapOf<String, ContinuousQuery<Any, Any>>()
        val listenerNames = listOf("RULES", "ACTION_CONFIGS", "CONNECTOR_CONFIGS")
        val cursors = listenerNames.associateWith { mockk<QueryCursor<Cache.Entry<Any, Any>>>(relaxed = true) }
        val caches = mutableMapOf<String, IgniteCache<Any, Any>>()
        every { ignite.getOrCreateCache(any<CacheConfiguration<Any, Any>>()) } answers {
            val configuration = firstArg<CacheConfiguration<Any, Any>>()
            val name = configuration.name
            caches.getOrPut(name) {
                mockk<IgniteCache<Any, Any>>(relaxed = true).also { cache ->
                every { cache.get(any()) } returns null
                    val rows = mockk<FieldsQueryCursor<List<*>>>()
                    every { cache.name } returns name
                    every { cache.getConfiguration(any<Class<CacheConfiguration<Any, Any>>>()) } returns configuration
                    every { rows.all } returns emptyList()
                    every { cache.query(any<SqlFieldsQuery>()) } returns rows
                    every { cache.query(any<ContinuousQuery<Any, Any>>()) } answers {
                        queries[name] = firstArg()
                        requireNotNull(cursors[name])
                    }
                    cache.prepareEmptyOwnedSessionHeaderScan(configuration.name)
                }
            }
        }
        every { ignite.cache<Any, Any>(any()) } answers { requireNotNull(caches[firstArg<String>()]) }
        val creationLock = mockk<IgniteLock>()
        every { ignite.reentrantLock(any(), any(), any(), any()) } returns creationLock
        every { creationLock.tryLock(any(), TimeUnit.MILLISECONDS) } returns true
        every { creationLock.unlock() } returns Unit
        val nativeCloseFailure = IllegalStateException("native rule cursor close failed")
        val igniteFailure = IllegalStateException("native Ignite close failed")
        val closeAttempted = CountDownLatch(1)
        every { requireNotNull(cursors["RULES"]).close() } answers {
            closeAttempted.countDown()
            throw nativeCloseFailure
        }
        ignite.prepareEmptyOwnedSessionSchema()
        val storage = IgniteStorageManager(ignite, CacheConfigurations.fromJson(JsonObject()))
        Application.storageManager = storage
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val deploymentsAtIgniteClose = AtomicReference<Set<String>>()
        val deploymentAtIgniteClose = AtomicReference<Result<Future<String>>>()
        every { ignite.close() } answers {
            deploymentsAtIgniteClose.set(vertx.deploymentIDs().toSet())
            deploymentAtIgniteClose.set(runCatching { vertx.deployVerticle(object : CoroutineVerticle() {}) })
            if (igniteCloseFails) throw igniteFailure
        }
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val callbackExecutor = Executors.newSingleThreadExecutor()
        val callbackEntered = CountDownLatch(1)
        val releaseCallback = CountDownLatch(1)
        val sourceReads = AtomicInteger()
        var closing: Deferred<Throwable?>? = null
        try {
            withTimeout(20_000) { vertx.deployVerticle(RuleEngineVerticle()).coAwait() }
            assertEquals(listenerNames.toSet(), queries.keys)
            val event = mockk<CacheEntryEvent<Any, Any>>()
            every { event.source } answers {
                sourceReads.incrementAndGet()
                callbackEntered.countDown()
                check(releaseCallback.await(10, TimeUnit.SECONDS))
                requireNotNull(caches["RULES"]) // 保持真实 listener 在途，不依赖 handler 读取 value。
            }
            every { event.eventType } returns EventType.CREATED
            val listener = requireNotNull(queries["RULES"]).localListener
            val callback = callbackExecutor.submit { listener.onUpdated(listOf(event)) }
            assertTrue(callbackEntered.await(5, TimeUnit.SECONDS))
            val lifecycle = BrokerLifecycle(vertx, storage)
            val shutdown = scope.async { runCatching { lifecycle.shutdown() }.exceptionOrNull() }
            closing = shutdown
            assertTrue(closeAttempted.await(5, TimeUnit.SECONDS))

            assertNull(withTimeoutOrNull(150) { shutdown.await(); true },
                "A native close failure must not skip the in-flight callback drain")
            verify(exactly = 0) { ignite.close() }
            listener.onUpdated(listOf(event))
            assertEquals(1, sourceReads.get(), "The stopped registration must reject late native events")

            releaseCallback.countDown()
            callback.get(5, TimeUnit.SECONDS)
            val failure = requireNotNull(withTimeout(10_000) { shutdown.await() })
            assertTrue(failures(failure).any { it === nativeCloseFailure },
                "The original cursor failure must survive RuleEngine and Broker aggregation")
            if (igniteCloseFails) {
                assertTrue(failures(failure).any { it === igniteFailure },
                    "A later Ignite failure must remain observable alongside the cursor failure")
            }
            assertTrue(requireNotNull(deploymentsAtIgniteClose.get()).isEmpty(),
                "Owned deployments must drain before native Ignite close starts")
            val lateDeployment = requireNotNull(deploymentAtIgniteClose.get()).getOrThrow()
            assertTrue(lateDeployment.isComplete,
                "Closed Vert.x must reject deployment immediately instead of leaving a pending future")
            assertTrue(lateDeployment.failed(),
                "The real Vert.x instance must reject deployment before native Ignite close starts")
            assertEquals("Vert.x closed", lateDeployment.cause()?.message)

            val repeated = requireNotNull(runCatching { lifecycle.shutdown() }.exceptionOrNull())
            assertTrue(failures(repeated).any { it === nativeCloseFailure })
            listener.onUpdated(listOf(event))
            assertEquals(1, sourceReads.get())
            cursors.values.forEach { cursor -> verify(exactly = 1) { cursor.close() } }
            verify(exactly = 1) { ignite.close() }
            assertFalse(shutdown.isCancelled)
        } finally {
            releaseCallback.countDown()
            try {
                closing?.let { withTimeout(10_000) { it.join() } }
            } finally {
                callbackExecutor.shutdown()
                try {
                    assertTrue(callbackExecutor.awaitTermination(5, TimeUnit.SECONDS))
                } finally {
                    scope.cancel()
                    try {
                        withTimeout(10_000) { vertx.close().coAwait() }
                    } finally {
                        previousStorage?.let { Application.storageManager = it }
                    }
                }
            }
        }
    }

    private fun failures(error: Throwable): Sequence<Throwable> = sequence {
        yield(error)
        error.cause?.let { yieldAll(failures(it)) }
        error.suppressed.forEach { yieldAll(failures(it)) }
    }
}
