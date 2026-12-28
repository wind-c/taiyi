package com.wind.taiyi.e2e.session

import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.storage.ignite.SessionMigrationPhase
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteTransactions
import org.apache.ignite.configuration.BinaryConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.configuration.WALMode
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.internal.IgniteEx
import org.apache.ignite.internal.processors.cache.persistence.GridCacheDatabaseSharedManager
import org.apache.ignite.logger.java.JavaLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.apache.ignite.transactions.Transaction
import java.io.File
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method
import java.lang.reflect.Proxy
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.logging.Level
import java.util.logging.Logger

/** Shared native-process mechanics for the two session WAL recovery fixtures. */
internal object SessionProcessTestSupport {
    fun <T> withOwnedProcesses(block: (MutableList<Process>) -> T): T {
        val nodes = mutableListOf<Process>()
        var primaryFailure: Throwable? = null
        try {
            return block(nodes)
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val failures = mutableListOf<Throwable>()
            nodes.asReversed().forEach { node ->
                runCatching {
                    if (node.isAlive) {
                        node.destroyForcibly()
                        check(node.waitFor(15, TimeUnit.SECONDS)) { "Owned session test JVM ${node.pid()} remains alive" }
                    }
                    listOf(node.inputStream, node.errorStream, node.outputStream).forEach { it.close() }
                }.onFailure { failures.add(it) }
            }
            if (failures.isNotEmpty()) {
                val cleanup = IllegalStateException("Session process cleanup failed", failures.first())
                failures.drop(1).forEach(cleanup::addSuppressed)
                primaryFailure?.addSuppressed(cleanup) ?: throw cleanup
            }
        }
    }

    fun launch(
        directory: Path,
        nodeClass: Class<*>,
        mode: String,
        point: String,
        nonce: String,
        owned: MutableList<Process>,
        extraArguments: List<String> = emptyList()
    ): Process {
        val ports = mutableListOf<ServerSocket>()
        var primaryFailure: Throwable? = null
        try {
            repeat(2) {
                ServerSocket().also { ports.add(it) }.bind(InetSocketAddress("127.0.0.1", 0))
            }
            val executable = if (System.getProperty("os.name").startsWith("Windows", ignoreCase = true)) "java.exe" else "java"
            val java = Path.of(System.getProperty("java.home"), "bin", executable)
            val arguments = listOf("-Xms64m", "-Xmx256m", "-XX:MaxDirectMemorySize=256m", "-XX:ActiveProcessorCount=2",
                "-Dfile.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8",
                "-Djava.net.preferIPv4Stack=true", "-DIGNITE_UPDATE_NOTIFIER=false", "-DIGNITE_QUIET=true") +
                MODULE_OPENS + listOf("-cp", runtimeClasspath(nodeClass), nodeClass.name,
                    mode, point, directory.toString(), nonce, ports[0].localPort.toString(), ports[1].localPort.toString()) + extraArguments
            val argumentFile = directory.resolve("$mode.args")
            Files.writeString(argumentFile, arguments.joinToString("\n") { argument ->
                "\"" + argument.replace("\\", "\\\\").replace("\"", "\\\"") + "\""
            })
            // Keep both port reservations until all setup has succeeded; the child owns them after launch.
            ports.forEach { it.close() }
            return ProcessBuilder(java.toString(), "@$argumentFile").directory(directory.toFile())
                .redirectErrorStream(true).redirectOutput(directory.resolve("$mode.log").toFile())
                .start().also { owned.add(it) }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            ports.forEach { port ->
                runCatching { port.close() }.onFailure { cleanup ->
                    primaryFailure?.addSuppressed(cleanup) ?: throw cleanup
                }
            }
        }
    }

    private fun runtimeClasspath(nodeClass: Class<*>): String {
        val entries = linkedSetOf<String>()
        // Gradle's worker java.class.path contains only its bootstrap; application entries are URLs.
        generateSequence(nodeClass.classLoader) { it.parent }.filterIsInstance<URLClassLoader>().forEach { loader ->
            loader.urLs.filter { it.protocol == "file" }.forEach { entries.add(Path.of(it.toURI()).toString()) }
        }
        listOf(javaClass, nodeClass, SessionMigrationPhase::class.java).forEach {
            entries.add(Path.of(it.protectionDomain.codeSource.location.toURI()).toString())
        }
        System.getProperty("java.class.path").split(File.pathSeparator).filter(String::isNotBlank).forEach { entries.add(it) }
        return entries.joinToString(File.pathSeparator)
    }

    fun awaitMarker(process: Process, directory: Path): JsonObject {
        val marker = directory.resolve("kill-marker.json")
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90)
        while (System.nanoTime() < deadline) {
            if (Files.exists(marker)) return JsonObject(Files.readString(marker))
            check(process.isAlive) { "Writer exited before its commit gate: ${logTail(directory, "write")}" }
            Thread.sleep(25)
        }
        error("Writer did not reach its commit gate: ${logTail(directory, "write")}")
    }

    // The native launcher may emit platform-encoded bytes before the JVM's UTF-8 settings apply.
    // Replace malformed bytes so collecting diagnostics never hides the process outcome.
    fun logTail(directory: Path, mode: String): String =
        String(Files.readAllBytes(directory.resolve("$mode.log")), Charsets.UTF_8).takeLast(8000)

    fun disableCheckpoints(ignite: Ignite) {
        // Await the native disable before any target write so a checkpoint cannot mask WAL replay.
        val database = (ignite as IgniteEx).context().cache().context<Any, Any>().database()
            as GridCacheDatabaseSharedManager
        database.enableCheckpoints(false).get()
    }

    fun atCommit(ignite: Ignite, before: (() -> Unit)? = null, after: (() -> Unit)? = null): Ignite =
        proxy(Ignite::class.java, ignite) { method, args ->
            val result = invoke(method, ignite, args)
            if (method.name != "transactions") result else {
                val transactions = result as IgniteTransactions
                proxy(IgniteTransactions::class.java, transactions) { txMethod, txArgs ->
                    val transaction = invoke(txMethod, transactions, txArgs)
                    if (txMethod.name != "txStart") transaction else {
                        val tx = transaction as Transaction
                        var committed = false
                        proxy(Transaction::class.java, tx) { operation, operationArgs ->
                            if (operation.name == "commit") before?.invoke()
                            val result = invoke(operation, tx, operationArgs)
                            if (operation.name == "commit") committed = true
                            // Observe the native commit/close boundary without adding durability
                            // operations that the production call would not perform.
                            if (operation.name == "close" && committed) {
                                after?.invoke()
                            }
                            result
                        }
                    }
                }
            }
        }

    private fun <T : Any> proxy(type: Class<T>, delegate: T, call: (Method, Array<out Any?>?) -> Any?): T =
        type.cast(Proxy.newProxyInstance(type.classLoader, arrayOf(type)) { _, method, args ->
            if (method.declaringClass == Any::class.java) invoke(method, delegate, args)
            else call(method, args)
        })

    private fun invoke(method: Method, delegate: Any, args: Array<out Any?>?): Any? = try {
        method.invoke(delegate, *(args ?: emptyArray()))
    } catch (failure: InvocationTargetException) {
        throw failure.targetException
    }

    fun awaitKill(directory: Path, point: String, nonce: String, receipt: JsonObject? = null): Nothing {
        val marker = JsonObject().put("pid", ProcessHandle.current().pid()).put("nonce", nonce)
            .put("point", point).put("checkpointsDisabled", true)
        if (receipt != null) marker.put("receipt", receipt)
        publish(directory.resolve("kill-marker.json"), marker)
        CountDownLatch(1).await()
        error("The parent must terminate this owned JVM")
    }

    fun publish(target: Path, json: JsonObject) {
        val temporary = Files.createTempFile(target.parent, ".session-process-", ".tmp")
        try {
            Files.writeString(temporary, json.encode())
            Files.move(temporary, target)
        } catch (failure: Throwable) {
            runCatching { Files.deleteIfExists(temporary) }.onFailure { failure.addSuppressed(it) }
            throw failure
        }
    }

    fun configuration(workDirectory: Path, discoveryPort: Int, communicationPort: Int, identity: String) =
        IgniteConfiguration().apply {
            setIgniteInstanceName(identity)
            setConsistentId(identity)
            setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
            setWorkDirectory(workDirectory.toString())
            setLocalHost("127.0.0.1")
            setFailureHandler(StopNodeFailureHandler())
            setMetricsLogFrequency(0)
            setPeerClassLoadingEnabled(false)
            setClientConnectorConfiguration(null)
            setConnectorConfiguration(null)
            setBinaryConfiguration(BinaryConfiguration().setCompactFooter(false))
            setGridLogger(JavaLogger(Logger.getAnonymousLogger().apply { level = Level.WARNING }, false))
            setPublicThreadPoolSize(2)
            setSystemThreadPoolSize(2)
            setStripedPoolSize(2)
            setQueryThreadPoolSize(2)
            setDataStreamerThreadPoolSize(2)
            setServiceThreadPoolSize(2)
            setUtilityCachePoolSize(2)
            setManagementThreadPoolSize(2)
            setRebalanceThreadPoolSize(1)
            setDiscoverySpi(TcpDiscoverySpi().apply {
                setLocalAddress("127.0.0.1")
                setLocalPort(discoveryPort)
                setLocalPortRange(0)
                setIpFinder(TcpDiscoveryVmIpFinder(true).setAddresses(listOf("127.0.0.1:$discoveryPort")))
            })
            setCommunicationSpi(TcpCommunicationSpi().apply {
                setLocalAddress("127.0.0.1")
                setLocalPort(communicationPort)
                setLocalPortRange(0)
                setSelectorsCount(1)
                setConnectionsPerNode(1)
            })
            setDataStorageConfiguration(DataStorageConfiguration().apply {
                setWalMode(WALMode.LOG_ONLY)
                setWalSegments(2)
                setWalSegmentSize(4 * 1024 * 1024)
                setCheckpointFrequency(60_000)
                setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                    setInitialSize(32L * 1024 * 1024)
                    setMaxSize(128L * 1024 * 1024)
                    setPersistenceEnabled(true)
                })
            })
        }

    private val MODULE_OPENS = listOf("java.io", "java.nio", "java.util", "java.lang.invoke", "java.lang",
        "sun.nio.ch", "java.time", "java.math").map { "--add-opens=java.base/$it=ALL-UNNAMED" } +
        "--add-opens=java.sql/java.sql=ALL-UNNAMED"
}
