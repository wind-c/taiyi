package com.wind.taiyi.ignite

import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.Application
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import java.io.File
import java.lang.management.ManagementFactory
import java.nio.file.Files

/**
 * Abstract base class for Ignite-based storage tests
 * Provides common Ignite instance lifecycle management
 */
abstract class AbstractIgniteTest {

  protected lateinit var ignite: Ignite
  protected val workDir: File = Files.createTempDirectory("ignite-test-${getTestSuffix()}").toFile()
  protected val igniteName: String = "ignite-test"

  @BeforeEach
  fun setUp() {
    checkJvmParameters()
    initApplicationGlobals()
    start()
    afterIgniteStarted()
  }

  @AfterEach
  fun tearDown() {
    try {
      beforeCleanup()
      ignite.close()
      afterCleanup()
    } catch (e: Exception) {
      // Ignore cleanup errors
    }

    // Clean up persistent data
    if (workDir.isDirectory && workDir.exists()) {
      deleteDirectory(workDir)
    }
  }

  /**
   * Get unique suffix for test directory
   */
  protected abstract fun getTestSuffix(): String

  /**
   * Hook for subclasses to perform initialization after Ignite starts
   */
  protected open fun afterIgniteStarted() {
    // Default implementation does nothing
  }

  /**
   * Hook for subclasses to perform cleanup before Ignite shutdown
   */
  protected open fun beforeCleanup() {
    // Default implementation does nothing
  }

  /**
   * Hook for subclasses to perform cleanup after Ignite shutdown
   */
  protected open fun afterCleanup() {
    // Default implementation does nothing
  }

  /**
   * Check required JVM parameters for Ignite
   */
  private fun checkJvmParameters() {
    val jvmArgs = ManagementFactory.getRuntimeMXBean().inputArguments
    val requiredArgs = listOf(
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED"
    )

    for (arg in requiredArgs) {
      if (!jvmArgs.any { it.contains(arg) }) {
        throw IllegalStateException("Required JVM argument not found: $arg. Please add Ignite JVM parameters.")
      }
    }
  }

  /**
   * Initialize Application global state required by storage classes.
   * In production, Application.main() sets these, but tests don't run main().
   */
  private fun initApplicationGlobals() {
    Application.nodeId = "test-node"
    Application.shardKeyGenerator = ShardingKeyGenerator()
  }

  /**
   * Create unified Ignite configuration
   */
  protected open fun createIgniteConfiguration(): IgniteConfiguration {
    return IgniteConfiguration().apply {
      userAttributes = mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION)
      setIgniteInstanceName(igniteName)
      setClientMode(false)
      setClusterStateOnStart(org.apache.ignite.cluster.ClusterState.ACTIVE)

      // Configure discovery
      setDiscoverySpi(TcpDiscoverySpi().apply {
        setIpFinder(TcpDiscoveryVmIpFinder().apply {
          setAddresses(listOf("127.0.0.1:47500..47509"))
        })
      })

      // Configure data storage for persistence
      setDataStorageConfiguration(DataStorageConfiguration().apply {
        setStoragePath(File(workDir, "db").absolutePath)
        setWalPath(File(workDir, "wal").absolutePath)
        setWalArchivePath(File(workDir, "wal-archive").absolutePath)

        setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
          setName("default")
          setInitialSize(64 * 1024 * 1024L)
          setMaxSize(128 * 1024 * 1024L)
          setPersistenceEnabled(true)
        })
      })
    }
  }

  /**
   * Start Ignite with unified configuration
   */
  private fun start() {
    val cfg = createIgniteConfiguration()
    ignite = Ignition.start(cfg)
    ignite.cluster().active(true)

    // Block until cluster state is actually ACTIVE before creating caches
    val deadline = System.currentTimeMillis() + 10_000
    while (ignite.cluster().state() != org.apache.ignite.cluster.ClusterState.ACTIVE) {
      if (System.currentTimeMillis() > deadline) {
        throw IllegalStateException("Ignite cluster did not become ACTIVE within 10s")
      }
      Thread.sleep(100)
    }

    afterStart()
  }

  /**
   * Hook for subclasses to perform initialization after Ignite starts
   */
  protected open fun afterStart() {
    // Default implementation does nothing
  }

  /**
   * Restart Ignite and verify persistence
   */
  protected fun restartIgniteAndVerifyPersistence(
    setupBlock: () -> Unit,
    verificationBlock: () -> Unit
  ) {
    // Setup data
    setupBlock()

    // Stop current instance
    ignite.close()

    // Restart with same configuration
    start()

    // Execute verification
    verificationBlock()
  }

  /**
   * Helper method to recursively delete directory
   */
  private fun deleteDirectory(directory: File): Boolean {
    if (directory.exists()) {
      directory.listFiles()?.forEach { file ->
        if (file.isDirectory) {
          deleteDirectory(file)
        } else {
          file.delete()
        }
      }
    }
    return directory.delete()
  }
}
