package com.wind.taiyi.config

import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.configureBlockingTasks
import io.mockk.every
import io.mockk.mockk
import io.mockk.mockkStatic
import io.mockk.unmockkStatic
import io.mockk.verify
import io.vertx.config.ConfigRetriever
import io.vertx.config.ConfigRetrieverOptions
import io.vertx.core.Future
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.file.FileSystem
import io.vertx.core.file.FileSystemException
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.io.IOException
import java.nio.file.AccessDeniedException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class ConfigLoaderLifecycleTest {
    @TempDir
    lateinit var directory: Path

    @Test // 调用者不在 Vert.x context 时，配置源探测仍受共享 worker 额度限制，并在容量恢复后继续工作。
    fun `source discovery rejects shared worker saturation and recovers outside a Vertx context`() = runBlocking {
        val vertx = Vertx.vertx()
        vertx.configureBlockingTasks(maxConcurrent = 1, maxQueued = 0)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val occupied = async(Dispatchers.Default) {
            vertx.orCreateContext.awaitBlockingUnordered {
                entered.complete(Unit)
                check(release.await(10, TimeUnit.SECONDS))
            }
        }
        try {
            withTimeout(5_000) { entered.await() }

            val failure = runCatching { ConfigLoader.loadConfig(vertx, directory.toString()) }.exceptionOrNull()

            assertTrue(failure is BlockingTaskRejectedException, "Source discovery must use the shared finite worker admission")
            release.countDown()
            withTimeout(5_000) { occupied.await() }
            val loaded = withTimeout(5_000) { ConfigLoader.loadConfig(vertx, directory.toString()) }
            assertEquals(8080, loaded.api.port)
        } finally {
            release.countDown()
            withContext(NonCancellable) {
                occupied.cancelAndJoin()
                vertx.close().coAwait()
            }
        }
    }

    @Test
    fun `a successful configuration read closes its retriever once`() = withRetriever {
        val loaded = ConfigLoader.loadConfig(vertx, directory.toString())

        assertEquals(21883, loaded.mqtt.tcp.port)
        verify(exactly = 1) { retriever.close() }
        verify(exactly = 1) { ConfigRetriever.create(vertx, any<ConfigRetrieverOptions>()) }
    }

    @Test
    fun `one shot loading disables periodic configuration scans`() = withRetriever {
        ConfigLoader.loadConfig(vertx, directory.toString())

        assertEquals(1, options.size)
        assertEquals(0L, options.single().scanPeriod)
    }

    @ParameterizedTest // 不可读或来源选择后消失的原生文件都必须带路径报错，不得回退默认值。
    @ValueSource(strings = ["access-denied", "selected-native-removed"])
    fun `native configuration access denial and selected source disappearance fail with their path`(outcome: String) = runBlocking {
        val source = "$directory/vertx.yaml"
        if (outcome == "selected-native-removed") Files.writeString(directory.resolve("vertx.yaml"), "{}")
        val cause = if (outcome == "access-denied") AccessDeniedException(source) else NoSuchFileException(source)
        val fileSystemFailure = FileSystemException(cause)
        val fileSystem = mockk<FileSystem>()
        val vertx = mockk<Vertx>()
        val metadataOwner = Vertx.vertx()
        every { vertx.orCreateContext } returns metadataOwner.orCreateContext
        every { vertx.fileSystem() } returns fileSystem
        every { fileSystem.props(any()) } returns Future.failedFuture(FileSystemException(NoSuchFileException("missing optional file")))
        every { fileSystem.props(source) } returns Future.failedFuture(fileSystemFailure)

        try {
            val result = runCatching { ConfigLoader.loadConfig(vertx, directory.toString()) }

            assertReadFailure(result, cause)
            assertTrue(causes(requireNotNull(result.exceptionOrNull())).any { it === fileSystemFailure })
            verify(exactly = 1) { fileSystem.props(source) }
        } finally {
            metadataOwner.close().coAwait()
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["success", "read-failure", "cancel"])
    fun `configuration loading retains its owner until asynchronous close completes`(outcome: String) = withRetriever {
        Files.writeString(directory.resolve("mqtt.yaml"), "{}")
        val readEntered = CompletableDeferred<Unit>()
        val closeEntered = CompletableDeferred<Unit>()
        val reading = Promise.promise<JsonObject>()
        val closing = Promise.promise<Void>()
        val readFailure = IOException("configuration store read failed")
        val observed = CompletableDeferred<Result<TaiyiConfig>>()
        every { retriever.config } answers {
            readEntered.complete(Unit)
            reading.future()
        }
        every { retriever.close() } answers {
            closeEntered.complete(Unit)
            closing.future()
        }
        val loading = launch(start = CoroutineStart.UNDISPATCHED) {
            observed.complete(runCatching { ConfigLoader.loadConfig(vertx, directory.toString()) })
        }
        try {
            withTimeout(5_000) { readEntered.await() }
            when (outcome) {
                "success" -> reading.complete(config)
                "read-failure" -> reading.fail(readFailure)
                else -> loading.cancel(CancellationException("configuration load cancelled"))
            }
            withTimeout(5_000) { closeEntered.await() }

            assertNull(withTimeoutOrNull(150) { observed.await(); true },
                "A configuration result cannot escape while its provider is still closing")
            assertFalse(loading.isCompleted)
            closing.complete()
            withTimeout(5_000) { loading.join() }
            val result = withTimeout(5_000) { observed.await() }
            when (outcome) {
                "success" -> assertEquals(21883, result.getOrThrow().mqtt.tcp.port)
                "read-failure" -> assertReadFailure(result, readFailure)
                else -> assertTrue(result.exceptionOrNull() is CancellationException,
                    "Cancelling a load must not return default or partial configuration")
            }
            val expectedReads = if (outcome == "success") 2 else 1
            verify(exactly = expectedReads) { retriever.close() }
            verify(exactly = expectedReads) { ConfigRetriever.create(vertx, any<ConfigRetrieverOptions>()) }
        } finally {
            reading.tryComplete(config)
            closing.tryComplete()
            withContext(NonCancellable) { loading.cancelAndJoin() }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["read-failure", "cancel"])
    fun `a close failure does not replace the original read failure or cancellation`(outcome: String) = withRetriever {
        Files.writeString(directory.resolve("mqtt.yaml"), "{}")
        val readEntered = CompletableDeferred<Unit>()
        val reading = Promise.promise<JsonObject>()
        val readFailure = IOException("configuration store read failed")
        val closeFailure = IOException("configuration store close failed")
        val observed = CompletableDeferred<Result<TaiyiConfig>>()
        every { retriever.config } answers {
            readEntered.complete(Unit)
            reading.future()
        }
        every { retriever.close() } returns Future.failedFuture(closeFailure)
        val loading = launch(start = CoroutineStart.UNDISPATCHED) {
            observed.complete(runCatching { ConfigLoader.loadConfig(vertx, directory.toString()) })
        }
        try {
            withTimeout(5_000) { readEntered.await() }
            if (outcome == "cancel") loading.cancel(CancellationException("configuration load cancelled"))
            else reading.fail(readFailure)
            withTimeout(5_000) { loading.join() }
            val result = withTimeout(5_000) { observed.await() }
            val failure = result.exceptionOrNull()
            assertNotNull(failure)
            if (outcome == "cancel") assertTrue(failure is CancellationException)
            else assertReadFailure(result, readFailure)
            val related = causes(requireNotNull(failure))
                .flatMap { it.suppressed.asSequence() }
                .flatMap { causes(it) }
            assertTrue(related.any { it === closeFailure }, "The provider close failure must remain observable")
            verify(exactly = 1) { retriever.close() }
            verify(exactly = 1) { ConfigRetriever.create(vertx, any<ConfigRetrieverOptions>()) }
        } finally {
            reading.tryComplete(config)
            withContext(NonCancellable) { loading.cancelAndJoin() }
        }
    }

    @Test
    fun `a successful read cannot conceal a failed provider close`() = withRetriever {
        val closeFailure = IOException("configuration store close failed")
        every { retriever.close() } returns Future.failedFuture(closeFailure)

        val result = runCatching { ConfigLoader.loadConfig(vertx, directory.toString()) }

        val failure = result.exceptionOrNull()
        assertNotNull(failure)
        assertTrue(causes(requireNotNull(failure)).any { it === closeFailure })
        verify(exactly = 1) { retriever.close() }
    }

    @Test
    fun `an already cancelled load fails even when every configuration file is missing`() = withRetriever(sourceExists = false) {
        val observed = CompletableDeferred<Result<TaiyiConfig>>()
        val loading = launch(start = CoroutineStart.UNDISPATCHED) {
            currentCoroutineContext().cancel(CancellationException("cancelled before configuration loading"))
            observed.complete(runCatching { ConfigLoader.loadConfig(vertx, directory.toString()) })
        }
        withTimeout(5_000) { loading.join() }

        assertTrue(withTimeout(5_000) { observed.await() }.exceptionOrNull() is CancellationException)
        verify(exactly = 0) { ConfigRetriever.create(vertx, any<ConfigRetrieverOptions>()) }
    }

    @Test
    fun `cancellation during an already completed retrieval prevents a partial return and later reads`() = withRetriever {
        Files.writeString(directory.resolve("mqtt.yaml"), "{}")
        val observed = CompletableDeferred<Result<TaiyiConfig>>()
        val loading = launch(start = CoroutineStart.UNDISPATCHED) {
            val job = currentCoroutineContext().job
            every { retriever.config } answers {
                job.cancel(CancellationException("cancelled during configuration retrieval"))
                Future.succeededFuture(config)
            }
            observed.complete(runCatching { ConfigLoader.loadConfig(vertx, directory.toString()) })
        }
        withTimeout(5_000) { loading.join() }

        assertTrue(withTimeout(5_000) { observed.await() }.exceptionOrNull() is CancellationException)
        verify(exactly = 1) { retriever.close() }
        verify(exactly = 1) { ConfigRetriever.create(vertx, any<ConfigRetrieverOptions>()) }
    }

    private fun assertReadFailure(result: Result<TaiyiConfig>, expected: Throwable) {
        val failure = result.exceptionOrNull()
        assertNotNull(failure)
        val error = requireNotNull(failure)
        val source = directory.resolve("vertx.yaml").toString().replace('\\', '/')
        assertTrue(error.message.orEmpty().replace('\\', '/').contains(source), "A failed read must identify its file")
        assertTrue(causes(error).any { it === expected }, "The original read failure must remain available")
    }

    private fun causes(failure: Throwable): Sequence<Throwable> = generateSequence(failure) { it.cause }

    private fun withRetriever(sourceExists: Boolean = true, test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        if (sourceExists) Files.writeString(directory.resolve("vertx.yaml"), "{}")
        val vertx = Vertx.vertx()
        val retriever = mockk<ConfigRetriever>()
        val options = mutableListOf<ConfigRetrieverOptions>()
        val config = JsonObject().put("mqtt", JsonObject().put("tcp", JsonObject().put("port", 21883)))
        mockkStatic(ConfigRetriever::class)
        try {
            every { ConfigRetriever.create(vertx, any<ConfigRetrieverOptions>()) } answers {
                options.add(secondArg())
                retriever
            }
            every { retriever.config } returns Future.succeededFuture(config)
            every { retriever.close() } returns Future.succeededFuture()
            Fixture(vertx, retriever, options, config, this).test()
        } finally {
            unmockkStatic(ConfigRetriever::class)
            vertx.close().coAwait()
        }
    }

    private class Fixture(
        val vertx: Vertx,
        val retriever: ConfigRetriever,
        val options: List<ConfigRetrieverOptions>,
        val config: JsonObject,
        scope: CoroutineScope
    ) : CoroutineScope by scope
}
