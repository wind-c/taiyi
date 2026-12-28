package com.wind.taiyi.config

import com.wind.taiyi.storage.CacheName
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject

/**
 * Ignite WAL 默认值，与 org.apache.ignite.configuration.DataStorageConfiguration 保持一致。
 * 显式声明以便配置缺失时行为可预期。
 */
const val DEFAULT_WAL_SEGMENT_SIZE = 64 * 1024 * 1024
const val DEFAULT_WAL_SEGMENTS = 10
const val DEFAULT_WAL_MODE = "LOG_ONLY"
const val DEFAULT_MAX_WAL_ARCHIVE_SIZE = 1024L * 1024L * 1024L
const val DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION = 16L * 1024 * 1024

/**
 * Ignite configuration
 */
data class IgniteConfig(
    val instanceName: String,
    val clientMode: Boolean,
    val peerClassLoadingEnabled: Boolean,
    val metricsLogFrequency: Long,
    val authenticationEnabled: Boolean,
    val discoverySpi: DiscoverySpi?,
    val communicationSpi: CommunicationSpi,
    val dataStorageConfiguration: DataStorageConfig,
    val cacheConfiguration: CacheConfigurations
) {
    companion object {
        fun fromJson(json: JsonObject): IgniteConfig {
            return IgniteConfig(
                instanceName = json.getString("instanceName", "taiyi-mqtt-broker"),
                clientMode = json.getBoolean("clientMode", false),
                peerClassLoadingEnabled = json.getBoolean("peerClassLoadingEnabled", true),
                metricsLogFrequency = json.getLong("metricsLogFrequency", 60000L),
                authenticationEnabled = json.getBoolean("authenticationEnabled", false),
                discoverySpi = DiscoverySpi.fromJson(
                    json.getJsonObject("discoverySpi")
                ),
                communicationSpi = CommunicationSpi.fromJson(
                    json.getJsonObject("communicationSpi", JsonObject())
                ),
                dataStorageConfiguration = DataStorageConfig.fromJson(
                    json.getJsonObject("dataStorageConfiguration", JsonObject())
                ),
                cacheConfiguration = CacheConfigurations.fromJson(
                    json.getJsonObject("cacheConfiguration", JsonObject())
                )
            )
        }
    }
}

data class DiscoverySpi(
    val type: String,
    val multicastGroup: String,
    val ipAddresses: List<String>
) {
    companion object {
        fun fromJson(json: JsonObject?): DiscoverySpi? {
            return json?.let {
                DiscoverySpi(
                    type = json.getString("type", "MULTICAST"),
                    multicastGroup = json.getString("multicastGroup", "228.10.10.158"), // 256MB
                    ipAddresses = json.getJsonArray("ipAddresses")?.map { it.toString() } ?: emptyList()
                )
            }
        }
    }
}

/**
 * CommunicationSpi configuration
 */
data class CommunicationSpi(
    val messageQueueLimit: Long,
    val slowClientQueueLimit: Long,
) {
    companion object {
        fun fromJson(json: JsonObject): CommunicationSpi {
            return CommunicationSpi(
                messageQueueLimit = json.getLong("messageQueueLimit", 1024),
                slowClientQueueLimit = json.getLong("slowClientQueueLimit", 100)
            )
        }
    }
}

/**
 * Data storage configuration
 *
 * WAL 相关参数用于控制 WAL 段预分配带来的磁盘占用。
 * Ignite 启动时会预先创建 walSegments 个 WAL 段文件，每段固定 walSegmentSize 字节，
 * 默认 10 x 64MB = 640MB/节点，与实际数据量无关。
 */
data class DataStorageConfig(
    val defaultDataRegionConfiguration: DataRegionConfig,
    val walSegmentSize: Int = DEFAULT_WAL_SEGMENT_SIZE,
    val walSegments: Int = DEFAULT_WAL_SEGMENTS,
    val walMode: String = DEFAULT_WAL_MODE,
    val maxWalArchiveSize: Long = DEFAULT_MAX_WAL_ARCHIVE_SIZE
) {
    companion object {
        fun fromJson(json: JsonObject): DataStorageConfig {
            // 允许 WAL 参数平铺在 dataStorageConfiguration 下，或收纳在 wal 子块中
            val wal = json.getJsonObject("wal", JsonObject())

            fun walValue(key: String): Any? = wal.getValue(key) ?: json.getValue(key)

            return DataStorageConfig(
                defaultDataRegionConfiguration = DataRegionConfig.fromJson(
                  json.getJsonObject("defaultDataRegionConfiguration", JsonObject())
                ),
                walSegmentSize = (walValue("walSegmentSize") as? Number)?.toInt() ?: DEFAULT_WAL_SEGMENT_SIZE,
                walSegments = (walValue("walSegments") as? Number)?.toInt() ?: DEFAULT_WAL_SEGMENTS,
                walMode = (walValue("walMode") as? String)?.uppercase() ?: DEFAULT_WAL_MODE,
                maxWalArchiveSize = (walValue("maxWalArchiveSize") as? Number)?.toLong() ?: DEFAULT_MAX_WAL_ARCHIVE_SIZE
            )
        }
    }
}

/**
 * Data region configuration
 */
data class DataRegionConfig(
    val name: String,
    val initialSize: Long,
    val maxSize: Long,
    val persistenceEnabled: Boolean,
    val metricsEnabled: Boolean
) {
    companion object {
        fun fromJson(json: JsonObject): DataRegionConfig {
            return DataRegionConfig(
                name = json.getString("name", "default"),
                initialSize = json.getLong("initialSize", 268435456L), // 256MB
                maxSize = json.getLong("maxSize", 1073741824L), // 1GB
                persistenceEnabled = json.getBoolean("persistenceEnabled", true),
                metricsEnabled = json.getBoolean("metricsEnabled", true)
            )
        }
    }
}

/**
 * Cache configurations collection
 */
data class CacheConfigurations(
    val clients: CacheConfig,
    val sessions: CacheConfig,
    val retainedMessages: CacheConfig,
    val subscriptions: CacheConfig,
    val inflightMessages: CacheConfig,
    val loginAuth: CacheConfig,
    val publishAcl: CacheConfig,
    val subscribeAcl: CacheConfig,
    val rules: CacheConfig,
    val actionConfigs: CacheConfig = CacheConfig(
        name = "ACTION_CONFIGS",
        cacheMode = "PARTITIONED",
        backups = 0,
        atomicityMode = "TRANSACTIONAL",
        writeSynchronizationMode = "FULL_SYNC",
        statisticsEnabled = false,
        indexedTypes = emptyList(),
        expiryPolicy = null,
        evictionPolicy = null
    ),
    val connectorConfigs: CacheConfig = CacheConfig(
        name = "CONNECTOR_CONFIGS",
        cacheMode = "PARTITIONED",
        backups = 0,
        atomicityMode = "TRANSACTIONAL",
        writeSynchronizationMode = "FULL_SYNC",
        statisticsEnabled = false,
        indexedTypes = emptyList(),
        expiryPolicy = null,
        evictionPolicy = null
    ),
    val ownedSessions: OwnedSessionCacheConfigurations = OwnedSessionCacheConfigurations.fromJson(JsonObject())
) {
    companion object {
        fun fromJson(json: JsonObject): CacheConfigurations {
            return CacheConfigurations(
                clients = CacheConfig.fromJson(json.getJsonObject("clients", JsonObject()), CacheName.CLIENTS),
                sessions = CacheConfig.fromJson(json.getJsonObject("sessions", JsonObject()), CacheName.SESSIONS),
                retainedMessages = CacheConfig.fromJson(json.getJsonObject("retainedMessages", JsonObject()), CacheName.RETAINED_MESSAGES),
                subscriptions = CacheConfig.fromJson(json.getJsonObject("subscriptions", JsonObject()), CacheName.SUBSCRIPTIONS),
                inflightMessages = CacheConfig.fromJson(json.getJsonObject("inflightMessages", JsonObject()), CacheName.INFLIGHT_MESSAGES),
                loginAuth = CacheConfig.fromJson(json.getJsonObject("loginAuth", JsonObject()), CacheName.LOGIN_AUTH),
                publishAcl = CacheConfig.fromJson(json.getJsonObject("publishAcl", JsonObject()), CacheName.PUBLISH_ACL),
                subscribeAcl = CacheConfig.fromJson(json.getJsonObject("subscribeAcl", JsonObject()), CacheName.SUBSCRIBE_ACL),
                rules = CacheConfig.fromJson(json.getJsonObject("rules", JsonObject()), CacheName.RULES),
                actionConfigs = CacheConfig.fromJson(json.getJsonObject("actionConfigs", JsonObject()), CacheName.ACTION_CONFIGS),
                connectorConfigs = CacheConfig.fromJson(json.getJsonObject("connectorConfigs", JsonObject()), CacheName.CONNECTOR_CONFIGS),
                ownedSessions = OwnedSessionCacheConfigurations.fromJson(json.getJsonObject("ownedSessions", JsonObject()))
            )
        }
    }
}

/** Session children and publication work share one transactional storage contract. */
data class OwnedSessionCacheConfigurations(
    val headers: CacheConfig,
    val subscriptions: CacheConfig,
    val inflight: CacheConfig,
    val cleanup: CacheConfig,
    val publications: CacheConfig,
    val receipts: CacheConfig = headers.copy(name = CacheName.INBOUND_QOS2_RECEIPTS_V1),
    val publicationCapacity: PublicationCapacityConfig = PublicationCapacityConfig(),
    val maxOutboundBytesPerSession: Long = DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION
) {
    companion object {
        fun fromJson(json: JsonObject): OwnedSessionCacheConfigurations {
            require(!json.containsKey("wills")) { "ownedSessions.wills is obsolete; configure the shared publications cache" }
            val outboundBytes = json.getValue("maxOutboundBytesPerSession", DEFAULT_MAX_OUTBOUND_BYTES_PER_SESSION)
            require(outboundBytes is Byte || outboundBytes is Short || outboundBytes is Int || outboundBytes is Long) {
                "ownedSessions.maxOutboundBytesPerSession must be an integer within the Long range"
            }
            val headers = CacheConfig.fromJson(json.getJsonObject("headers", JsonObject()), CacheName.SESSION_HEADERS_V2)
            // Shared publication and receipt caches inherit the durable header profile when
            // omitted. Explicit profiles are still checked for mode/backup consistency by
            // ConfigValidator and by the storage constructor.
            val publications = if (json.containsKey("publications")) {
                CacheConfig.fromJson(json.getJsonObject("publications"), CacheName.PUBLICATIONS_V1)
            } else headers.copy(name = CacheName.PUBLICATIONS_V1)
            val receipts = if (json.containsKey("receipts")) {
                CacheConfig.fromJson(json.getJsonObject("receipts"), CacheName.INBOUND_QOS2_RECEIPTS_V1)
            } else headers.copy(name = CacheName.INBOUND_QOS2_RECEIPTS_V1)
            return OwnedSessionCacheConfigurations(
                headers,
                CacheConfig.fromJson(json.getJsonObject("subscriptions", JsonObject()), CacheName.SESSION_SUBSCRIPTIONS_V2),
                CacheConfig.fromJson(json.getJsonObject("inflight", JsonObject()), CacheName.SESSION_INFLIGHT_V2),
                CacheConfig.fromJson(json.getJsonObject("cleanup", JsonObject()), CacheName.SESSION_CLEANUP_V2),
                publications,
                receipts,
                PublicationCapacityConfig.fromJson(json.getJsonObject("publicationCapacity", JsonObject())),
                (outboundBytes as Number).toLong()
            )
        }
    }
}

/** Limits frozen durable content and the separately retained protocol/control records. */
data class PublicationCapacityConfig(
    val maxPendingPublications: Long = 65_536,
    val maxPendingBytes: Long = 256L * 1024 * 1024,
    val maxReceiptSlots: Long = 1_048_576,
    val maxCompletedWillMarkers: Long = 65_536,
    val maxDeliveryPlanBytes: Long = 256L * 1024 * 1024,
    val maxDeliveryTargetSlots: Long = 1_048_576
) : java.io.Serializable {
    companion object {
        fun fromJson(json: JsonObject): PublicationCapacityConfig {
            fun limit(field: String, defaultValue: Long): Long {
                val raw = json.getValue(field, defaultValue)
                require(raw is Byte || raw is Short || raw is Int || raw is Long) {
                    "ownedSessions.publicationCapacity.$field must be an integer within the Long range"
                }
                return (raw as Number).toLong()
            }
            val defaults = PublicationCapacityConfig()
            return PublicationCapacityConfig(
                limit("maxPendingPublications", defaults.maxPendingPublications),
                limit("maxPendingBytes", defaults.maxPendingBytes),
                limit("maxReceiptSlots", defaults.maxReceiptSlots),
                limit("maxCompletedWillMarkers", defaults.maxCompletedWillMarkers),
                limit("maxDeliveryPlanBytes", defaults.maxDeliveryPlanBytes),
                limit("maxDeliveryTargetSlots", defaults.maxDeliveryTargetSlots)
            )
        }
    }
}

/**
 * Single cache configuration
 */
data class CacheConfig(
    val name: String,
    val cacheMode: String,
    val backups: Int,
    val atomicityMode: String,
    val writeSynchronizationMode: String,
    val statisticsEnabled: Boolean,
    val indexedTypes: List<IndexedTypeConfig>,
    val expiryPolicy: ExpiryPolicyConfig?,
    val evictionPolicy: EvictionPolicyConfig?
) {
    companion object {
        fun fromJson(json: JsonObject, defaultName: String = "default-cache"): CacheConfig {
            return CacheConfig(
                name = json.getString("name", defaultName),
                cacheMode = json.getString("cacheMode", "PARTITIONED"),
                backups = json.getInteger("backups", 1),
                atomicityMode = json.getString("atomicityMode", "TRANSACTIONAL"),
                writeSynchronizationMode = json.getString("writeSynchronizationMode", "FULL_SYNC"),
                statisticsEnabled = json.getBoolean("statisticsEnabled", false),
                indexedTypes = json.getJsonArray("indexedTypes", JsonArray()).map {
                    IndexedTypeConfig.fromJson(it as JsonObject)
                },
                expiryPolicy = json.getJsonObject("expiryPolicy")?.let { expiryConfig ->
                    ExpiryPolicyConfig.fromJson(expiryConfig)
                },
                evictionPolicy = json.getJsonObject("evictionPolicy")?.let { evictionConfig ->
                    EvictionPolicyConfig.fromJson(evictionConfig)
                }
            )
        }
    }
}

/**
 * Expiry policy configuration
 */
data class ExpiryPolicyConfig(
    val type: String,
    val duration: Long
) {
    companion object {
        fun fromJson(json: JsonObject): ExpiryPolicyConfig {
            return ExpiryPolicyConfig(
                type = json.getString("type", "ACCESSED"),
                duration = json.getLong("duration", 3600000L)
            )
        }
    }
}

/**
 * Eviction policy configuration
 */
data class EvictionPolicyConfig(
    val type: String,
    val maxSize: Int
) {
    companion object {
        fun fromJson(json: JsonObject): EvictionPolicyConfig {
            return EvictionPolicyConfig(
                type = json.getString("type", "LRU"),
                maxSize = json.getInteger("maxSize", 10000)
            )
        }
    }
}

/**
 * Indexed type configuration
 */
data class IndexedTypeConfig(
    val keyType: String,
    val valueType: String
) {
    companion object {
        fun fromJson(json: JsonObject): IndexedTypeConfig {
            return IndexedTypeConfig(
                keyType = json.getString("keyType", "java.lang.String"),
                valueType = json.getString("valueType", "java.lang.Object")
            )
        }
    }
}
