package com.wind.taiyi.storage.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.common.GlobalConstant
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.DEFAULT_MAX_WAL_ARCHIVE_SIZE
import com.wind.taiyi.config.DEFAULT_WAL_MODE
import com.wind.taiyi.config.DEFAULT_WAL_SEGMENT_SIZE
import com.wind.taiyi.config.DEFAULT_WAL_SEGMENTS
import com.wind.taiyi.config.DataStorageConfig
import com.wind.taiyi.config.IgniteConfig
import io.vertx.core.json.JsonObject
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.cache.CacheAtomicityMode
import org.apache.ignite.cache.CacheMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.cache.eviction.lru.LruEvictionPolicyFactory
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.BinaryConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.configuration.SqlConfiguration
import org.apache.ignite.configuration.WALMode
import org.apache.ignite.failure.NoOpFailureHandler
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.multicast.TcpDiscoveryMulticastIpFinder
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeUnit
import java.nio.file.Path
import javax.cache.expiry.AccessedExpiryPolicy
import javax.cache.expiry.CreatedExpiryPolicy
import javax.cache.expiry.Duration
import javax.cache.expiry.EternalExpiryPolicy
import javax.cache.expiry.ModifiedExpiryPolicy

object IgniteConfigurator {
    internal const val ADVERTISED_ENDPOINTS_ATTRIBUTE = "taiyi.broker.advertisedEndpoints"
    private const val VERTX_NODE_INFO_CACHE_NAME = "__vertx.nodeInfo"
    private const val VERTX_SUBS_CACHE_NAME = "__vertx.subs"

    private val logger = LoggerFactory.getLogger(IgniteConfigurator::class.java)

    /** Joins existing storage servers without assembling a broker or creating caches. */
    fun createMaintenanceClientConfiguration(config: IgniteConfig, nodeId: String, workDirectory: Path): IgniteConfiguration {
        require(nodeId.isNotBlank()) { "Maintenance node identity must not be blank" }
        require(!config.authenticationEnabled) { "Native Ignite authentication is not supported by this maintenance client" }
        val discovery = requireNotNull(config.discoverySpi) { "Maintenance requires explicit VM discovery addresses" }
        require(discovery.type == "VM" && discovery.ipAddresses.isNotEmpty() && discovery.ipAddresses.none { it.isBlank() }) {
            "Maintenance requires explicit VM discovery addresses"
        }
        return createBaseConfiguration(config, nodeId).apply {
            igniteInstanceName = "taiyi-session-inspect-$nodeId"
            isClientMode = true
            isPeerClassLoadingEnabled = false
            this.workDirectory = workDirectory.toAbsolutePath().toString()
            userAttributes = sessionDiscoveryAttributes()
            connectorConfiguration = null
            clientConnectorConfiguration = null
            binaryConfiguration = BinaryConfiguration().setCompactFooter(false)
            dataStorageConfiguration.defaultDataRegionConfiguration.isPersistenceEnabled = false
            (discoverySpi as TcpDiscoverySpi).apply {
                setJoinTimeout(30_000L)
                setClientReconnectDisabled(true)
            }
            publicThreadPoolSize = 2
            systemThreadPoolSize = 2
            stripedPoolSize = 2
            queryThreadPoolSize = 2
            serviceThreadPoolSize = 2
            dataStreamerThreadPoolSize = 2
            asyncCallbackPoolSize = 2
            setUtilityCachePoolSize(2)
            managementThreadPoolSize = 2
            rebalanceThreadPoolSize = 1
        }
    }

    fun createConfiguration(config: IgniteConfig, advertisedEndpoints: JsonObject? = null): IgniteConfiguration =
        createBaseConfiguration(config, Application.nodeId).also { igniteConfig ->
            applyVertxClusterConfiguration(igniteConfig)
            if (advertisedEndpoints != null) {
                igniteConfig.userAttributes = igniteConfig.userAttributes +
                    (ADVERTISED_ENDPOINTS_ATTRIBUTE to advertisedEndpoints.encode())
            }
        }

    private fun createBaseConfiguration(config: IgniteConfig, nodeId: String): IgniteConfiguration {
        val igniteConfig = IgniteConfiguration()

        // Basic configuration
        igniteConfig.apply {
            consistentId = nodeId
            igniteInstanceName = config.instanceName // 从数据类获取，已带默认值
            isClientMode = config.clientMode
            isPeerClassLoadingEnabled = config.peerClassLoadingEnabled
            isAuthenticationEnabled = config.authenticationEnabled
            metricsLogFrequency = config.metricsLogFrequency
            // 不因瞬时故障停止节点：原实现 StopNodeOrHaltFailureHandler 在检测到失败时
            // 直接 Stop 节点，集群拓扑一旦震荡（CPU 争抢/GC 停顿导致心跳超时）
            // 就会形成 "抖动 -> 停节点 -> 拓扑变化 -> 分布式查询失败 -> 更多抖动" 的正反馈，
            // 实测压测期间出现 servers=3 -> 1 -> 2 的拓扑崩塌，消息因订阅树查询失败而丢失。
            // 改为 NoOp：记录故障但不停止节点，由 Ignite 自身的故障检测与重连处理。
            failureHandler = NoOpFailureHandler()
            gridLogger = Slf4jLogger()
        }

        // Cluster state on start
        igniteConfig.setClusterStateOnStart(ClusterState.ACTIVE)

        // SQL engine configuration
        igniteConfig.sqlConfiguration = sqlConfiguration()

        // Communication SPI configuration
        igniteConfig.communicationSpi = TcpCommunicationSpi().apply {
            messageQueueLimit = config.communicationSpi.messageQueueLimit.toInt() // 数据类是 Long，SPI 是 Int
            slowClientQueueLimit = config.communicationSpi.slowClientQueueLimit.toInt()
        }

        // Data storage configuration (reading from nested DataStorageConfig data class)
        igniteConfig.dataStorageConfiguration = DataStorageConfiguration().apply {
            defaultDataRegionConfiguration = DataRegionConfiguration().apply {
                name = config.dataStorageConfiguration.defaultDataRegionConfiguration.name
                initialSize = config.dataStorageConfiguration.defaultDataRegionConfiguration.initialSize
                maxSize = config.dataStorageConfiguration.defaultDataRegionConfiguration.maxSize
                isPersistenceEnabled = config.dataStorageConfiguration.defaultDataRegionConfiguration.persistenceEnabled
                isMetricsEnabled = config.dataStorageConfiguration.defaultDataRegionConfiguration.metricsEnabled
            }
            applyWalTuning(config.dataStorageConfiguration, this)
        }


        // Cluster node discovery SPI configuration
        config.discoverySpi?.let{
            igniteConfig.discoverySpi = SessionDiscoverySpi().apply {
                ipFinder = when (config.discoverySpi.type.uppercase()) {
                    "MULTICAST" -> TcpDiscoveryMulticastIpFinder().apply {
                        setMulticastGroup(config.discoverySpi.multicastGroup)
                    }
                    else -> TcpDiscoveryVmIpFinder().apply {
                        setAddresses(config.discoverySpi.ipAddresses)
                    }
                }
            }
        }

        return igniteConfig
    }

    fun createConfiguration(config: JsonObject): IgniteConfiguration {
        val igniteConfig = IgniteConfiguration()

        // Basic configuration
        igniteConfig.apply {
            consistentId = Application.nodeId
            igniteInstanceName = config.getString("instanceName")
            isClientMode = config.getBoolean("clientMode", false)
            isPeerClassLoadingEnabled = config.getBoolean("peerClassLoadingEnabled", true)
            isAuthenticationEnabled = config.getBoolean("authenticationEnabled", false)
            metricsLogFrequency = config.getLong("metricsLogFrequency", 60000L)
            // 不因瞬时故障停止节点：原实现 StopNodeOrHaltFailureHandler 在检测到失败时
            // 直接 Stop 节点，集群拓扑一旦震荡（CPU 争抢/GC 停顿导致心跳超时）
            // 就会形成 "抖动 -> 停节点 -> 拓扑变化 -> 分布式查询失败 -> 更多抖动" 的正反馈，
            // 实测压测期间出现 servers=3 -> 1 -> 2 的拓扑崩塌，消息因订阅树查询失败而丢失。
            // 改为 NoOp：记录故障但不停止节点，由 Ignite 自身的故障检测与重连处理。
            failureHandler = NoOpFailureHandler()
            gridLogger = Slf4jLogger()
        }

        // Set cluster state to active
        igniteConfig.setClusterStateOnStart(ClusterState.ACTIVE)

        // Configure SQL engine (enable ignite-indexing functionality)
        igniteConfig.sqlConfiguration = sqlConfiguration()

        // TcpCommunication configuration
        config.getJsonObject("communicationSpi")?.let {
            igniteConfig.communicationSpi = TcpCommunicationSpi().apply {
                messageQueueLimit = it.getInteger("messageQueueLimit", 1024) // 设置消息队列限制
                slowClientQueueLimit = it.getInteger("slowClientQueueLimit",100)
            }
        }

        // Data storage configuration
        config.getJsonObject("dataStorageConfiguration")?.let{
            igniteConfig.dataStorageConfiguration = createDataStorageConfiguration(it)
        }

        // TcpDiscovery configuration
        config.getJsonObject("discoverySpi")?.let {
            igniteConfig.discoverySpi = SessionDiscoverySpi().apply {
                ipFinder = when (it.getString("type")){
                    "MULTICAST" -> TcpDiscoveryMulticastIpFinder().apply {
                      multicastGroup = it.getString("multicastGroup")
                    }
                    else -> TcpDiscoveryVmIpFinder().apply {
                        setAddresses(it.getJsonArray("ipAddresses")?.map { it.toString() } ?: emptyList())
                    }
                }
            }
        }

        applyVertxClusterConfiguration(igniteConfig)

        return igniteConfig
    }

    private fun applyVertxClusterConfiguration(igniteConfig: IgniteConfiguration) {
        igniteConfig.userAttributes = (igniteConfig.userAttributes ?: emptyMap()) + sessionDiscoveryAttributes()
        if (igniteConfig.discoverySpi == null) {
            igniteConfig.discoverySpi = SessionDiscoverySpi().setIpFinder(TcpDiscoveryMulticastIpFinder())
        }
        // Management uses Taiyi's authenticated API; unused Ignite REST also claims HTTP port 8080.
        igniteConfig.connectorConfiguration = null
        // IgniteClusterManager skips prepareConfig for an externally started Ignite instance.
        // Match its required full footer so registration processors can decode without a schema wait.
        igniteConfig.binaryConfiguration = BinaryConfiguration().setCompactFooter(false)
        // Pre-configure Vert.x internal caches as REPLICATED to avoid partition rebalancing race
        // on node join. Without this, __vertx.nodeInfo defaults to PARTITIONED mode, and a
        // newly joined node cannot find other nodes' NodeInfo until rebalancing completes.
        igniteConfig.setCacheConfiguration(
            createVertxInternalCacheConfiguration(VERTX_NODE_INFO_CACHE_NAME),
            createVertxInternalCacheConfiguration(VERTX_SUBS_CACHE_NAME)
        )
    }

    private fun sessionDiscoveryAttributes() = mapOf(
        LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION,
        SESSION_HEADER_UID_ATTRIBUTE to sessionHeaderSerialVersionUid
    )

    private fun sqlConfiguration(): SqlConfiguration = SqlConfiguration().apply {
        if (System.getProperty("org.graalvm.nativeimage.imagecode") == "runtime") {
            // Calcite/Janino generates bytecode classes at runtime, which Native Image cannot define.
            setQueryEnginesConfiguration(IndexingQueryEngineConfiguration().apply { isDefault = true })
        } else {
            setQueryEnginesConfiguration(
                IndexingQueryEngineConfiguration(),
                CalciteQueryEngineConfiguration().apply {
                    isDefault = true
                }
            )
        }
    }

    private fun createVertxInternalCacheConfiguration(name: String): CacheConfiguration<String, Any> {
        return CacheConfiguration<String, Any>(name).apply {
            cacheMode = CacheMode.REPLICATED
            atomicityMode = CacheAtomicityMode.ATOMIC
            writeSynchronizationMode = CacheWriteSynchronizationMode.FULL_SYNC
        }
    }

    private fun createDataStorageConfiguration(config: JsonObject): DataStorageConfiguration {
        val regionConfig = DataRegionConfiguration()

        config.getJsonObject("defaultDataRegionConfiguration")?.let { json ->
            regionConfig.apply {
                name = json.getString("name")
                initialSize = json.getLong("initialSize")
                maxSize = json.getLong("maxSize")
                setPersistenceEnabled(json.getBoolean("persistenceEnabled", false))
                setMetricsEnabled(json.getBoolean("metricsEnabled", false))
            }
        }

        val wal = config.getJsonObject("wal", JsonObject())

        fun walValue(key: String): Any? = wal.getValue(key) ?: config.getValue(key)

        return DataStorageConfiguration().apply {
            defaultDataRegionConfiguration = regionConfig
            walSegmentSize = (walValue("walSegmentSize") as? Number)?.toInt() ?: DEFAULT_WAL_SEGMENT_SIZE
            walSegments = (walValue("walSegments") as? Number)?.toInt() ?: DEFAULT_WAL_SEGMENTS
            walMode = resolveWalMode(walValue("walMode") as? String)
            maxWalArchiveSize = (walValue("maxWalArchiveSize") as? Number)?.toLong() ?: DEFAULT_MAX_WAL_ARCHIVE_SIZE
        }
    }

    /**
     * 应用 WAL 调优参数到 Ignite 的 DataStorageConfiguration。
     *
     * Ignite 启动时会预先创建 [DataStorageConfig.walSegments] 个 WAL 段文件，
     * 每段固定 [DataStorageConfig.walSegmentSize] 字节并零填满（mmap 模式），
     * 因此磁盘占用与实际数据量无关。调小这两个参数即可显著降低占用。
     */
    private fun applyWalTuning(config: DataStorageConfig, storage: DataStorageConfiguration) {
        storage.walSegmentSize = config.walSegmentSize
        storage.walSegments = config.walSegments
        storage.walMode = resolveWalMode(config.walMode)
        storage.maxWalArchiveSize = config.maxWalArchiveSize
    }

    /**
     * 解析 WAL 模式，未知取值回退到 Ignite 默认的 LOG_ONLY。
     */
    private fun resolveWalMode(mode: String?): WALMode {
        if (mode.isNullOrBlank()) return WALMode.LOG_ONLY

        return runCatching { WALMode.valueOf(mode.uppercase()) }
            .getOrElse {
                logger.warn("Unknown WAL mode '{}', falling back to LOG_ONLY", mode)
                WALMode.LOG_ONLY
            }
    }

    fun <T, U> applyCacheExternalConfiguration(cacheConfig: CacheConfiguration<T, U>, config: CacheConfig) {
        cacheConfig.name = config.name
        cacheConfig.setSqlSchema(GlobalConstant.SCHEMA_NAME)
        cacheConfig.setStatisticsEnabled(config.statisticsEnabled)

        // Enabling on-heap cache is required when eviction policy is configured
        cacheConfig.setOnheapCacheEnabled(true)

        // Number of backups
        cacheConfig.backups = config.backups

        // Cache mode
        cacheConfig.cacheMode = when (config.cacheMode) {
            "PARTITIONED" -> CacheMode.PARTITIONED
            "REPLICATED" -> CacheMode.REPLICATED
            else -> CacheMode.PARTITIONED
        }

        // Atomicity mode
        cacheConfig.atomicityMode = when (config.atomicityMode) {
            "TRANSACTIONAL" -> CacheAtomicityMode.TRANSACTIONAL
            "ATOMIC" -> CacheAtomicityMode.ATOMIC
            else -> CacheAtomicityMode.ATOMIC
        }

        // Write synchronization mode
        cacheConfig.writeSynchronizationMode = when (config.writeSynchronizationMode) {
            "FULL_SYNC" -> CacheWriteSynchronizationMode.FULL_SYNC
            "FULL_ASYNC" -> CacheWriteSynchronizationMode.FULL_ASYNC
            "PRIMARY_SYNC" -> CacheWriteSynchronizationMode.PRIMARY_SYNC
            else -> CacheWriteSynchronizationMode.PRIMARY_SYNC
        }

        // Expiration policy
        config.expiryPolicy?.let { expiryConfig ->
            val duration = Duration(TimeUnit.MILLISECONDS, expiryConfig.duration)
            val factory = when (expiryConfig.type) {
                "ACCESSED" -> AccessedExpiryPolicy.factoryOf(duration)
                "CREATED" -> CreatedExpiryPolicy.factoryOf(duration)
                "MODIFIED" -> ModifiedExpiryPolicy.factoryOf(duration)
                else -> EternalExpiryPolicy.factoryOf()
            }
            cacheConfig.setExpiryPolicyFactory(factory)
        }

        // Eviction policy
        config.evictionPolicy?.let { evictionConfig ->
            when (evictionConfig.type) {
                "LRU" -> {
                    cacheConfig.setEvictionPolicyFactory(LruEvictionPolicyFactory<T, U>(evictionConfig.maxSize))
                }
            }
        }

    }

}

