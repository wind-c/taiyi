package com.wind.taiyi.config

import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.auth.UserRoles
import io.vertx.core.json.JsonObject
import org.slf4j.LoggerFactory

/**
 * Ignite WAL 约束常量，与 org.apache.ignite.configuration.DataStorageConfiguration 保持一致。
 */
private const val MIN_WAL_SEGMENT_SIZE = 512 * 1024
private const val UNLIMITED_WAL_ARCHIVE = -1L

/**
 * Configuration validator
 */
class ConfigValidator {
    private val logger = LoggerFactory.getLogger(ConfigValidator::class.java)

    /**
     * Validate complete configuration
     */
    fun validate(config: TaiyiConfig): ValidationResult {
        val errors = mutableListOf<String>()
        val warnings = mutableListOf<String>()

        // Validate cluster configuration
        validateVertxConfig(config.vertx, errors, warnings)

        // Validate Verticle configuration
        validateVerticleConfig(config.verticles, errors, warnings)

        // Validate MQTT configuration
        validateMqttConfig(config.mqtt, errors, warnings)

        // Validate API configuration
        validateApiConfig(config.api, errors, warnings)
        errors.addAll(config.health.validationErrors())

        // Validate metrics configuration
        validateMetricsConfig(config.metrics, errors, warnings)

        // Validate tracing configuration
        validateTracingConfig(config.tracing, errors, warnings)

        // Validate Ignite configuration
        val (ignitePath, ignite) = if (config.vertx.cluster.enabled) "igniteCluster" to config.igniteCluster
            else "igniteStandalone" to config.igniteStandalone
        validateIgniteConfig(ignite, errors, warnings)
        validateCacheNames(ignite.cacheConfiguration, "$ignitePath.cacheConfiguration", errors)
        errors.addAll(config.storageLimits.validationErrors())

        // Validate security configuration
        validateSecurityConfig(config.security, errors, warnings)

        // Validate integrations configuration
        validateIntegrationsConfig(config.integrations, errors, warnings)

        // Validate port conflicts
        validatePortConflicts(config, errors)

        errors.addAll(validateProductionSecurity(config).errors)

        return ValidationResult(errors, warnings)
    }

    /** Shared by validated loading and direct Main deployment, before any child acquires resources. */
    fun validateProductionSecurity(config: TaiyiConfig): ValidationResult {
        val errors = mutableListOf<String>()
        if (RuntimeProfile.current() == "development") {
            return ValidationResult(errors, emptyList())
        }

        if (config.mqtt.allowAnonymous) {
            errors.add("mqtt.allowAnonymous must be false in production")
        }
        if (!config.mqtt.checkAuthorization) {
            errors.add("mqtt.checkAuthorization must be true in production")
        }

        val secret = config.api.jwt.secret
        validateProductionValue("api.jwt.secret", secret, errors, setOf(
            "taiyi-mqtt-broker-secret-key",
            "change-this-jwt-secret-before-production-use-please",
            "change-this-fallback-jwt-secret-before-production"
        ))
        if (secret.length < 32) {
            errors.add("api.jwt.secret must contain at least 32 characters in production")
        }

        for ((path, ssl) in listOf("mqtt.tcp.ssl" to config.mqtt.tcp.ssl,
            "mqtt.websocket.ssl" to config.mqtt.websocket.ssl, "api.ssl" to config.api.ssl)) {
            if (!ssl.enabled) {
                errors.add("$path.enabled must be true in production")
                continue
            }
            validateProductionValue("$path.keyStore", ssl.keyStore, errors)
            validateProductionValue("$path.keyStorePassword", ssl.keyStorePassword, errors, setOf("changeit"))
            if (ssl.trustStore.isNotBlank()) {
                validateProductionValue("$path.trustStore", ssl.trustStore, errors)
                validateProductionValue("$path.trustStorePassword", ssl.trustStorePassword, errors, setOf("changeit"))
            }
        }

        for ((providerIndex, provider) in config.security.authentication.providers.withIndex()) {
            if (provider.type != "memory") continue
            val users = provider.config["users"] as? List<*> ?: continue
            for ((userIndex, user) in users.withIndex()) {
                val values = when (user) {
                    is Map<*, *> -> user
                    is JsonObject -> user.map
                    else -> continue
                }
                if (values["username"] !is String) continue
                validateProductionValue(
                    "security.authentication.providers[$providerIndex].config.users[$userIndex].password",
                    values["password"] as? String, errors, setOf("admin123", "client123")
                )
            }
        }
        return ValidationResult(errors, emptyList())
    }

    private fun validateProductionValue(
        path: String,
        value: String?,
        errors: MutableList<String>,
        sampleValues: Set<String> = emptySet()
    ) {
        if (value.isNullOrBlank() || value.contains("\${") || value in sampleValues) {
            errors.add("$path must be explicitly configured without placeholders or sample values in production")
        }
    }

    private fun validateVertxConfig(vertx: VertxConfig, errors: MutableList<String>, warnings: MutableList<String>) {
        errors.addAll(vertx.cluster.validationErrors())
        for ((path, provider) in listOf("vertx.cluster.clusterManager" to vertx.cluster.clusterManager,
            "vertx.storageType" to vertx.storageType)) {
            if (!provider.equals("ignite", ignoreCase = true)) {
                errors.add("$path supports only Ignite; Hazelcast and other providers are not supported")
            }
        }

        if (vertx.eventBus.port <= 0 || vertx.eventBus.port > 65535) {
            errors.add("Cluster port must be between 1 and 65535")
        }

        if (vertx.eventBus.host.isBlank()) {
            errors.add("Cluster host cannot be empty")
        }

        if (vertx.blockingTasks.maxConcurrent <= 0) {
            errors.add("blockingTasks.maxConcurrent must be greater than 0")
        }
        if (vertx.blockingTasks.maxQueued < 0) {
            errors.add("blockingTasks.maxQueued must not be negative")
        }
        if (vertx.blockingTasks.maxConcurrent > vertx.workerPoolSize) {
            warnings.add("blockingTasks.maxConcurrent (${vertx.blockingTasks.maxConcurrent}) exceeds workerPoolSize (${vertx.workerPoolSize}); some admitted tasks will wait for a worker")
        }
    }

    private fun validateVerticleConfig(verticles: AllVerticleConfig, errors: MutableList<String>, warnings: MutableList<String>) {
        // Validate connection Verticle
        if (verticles.connection.instances <= 0) {
            errors.add("Connection verticle instances must be greater than 0")
        }
        if (verticles.connection.workerPoolSize <= 0) {
            errors.add("Connection verticle worker pool size must be greater than 0")
        }

        // Validate other Verticle configurations
        listOf(
            "remote" to verticles.remote,
            "api" to verticles.api,
            "rules" to verticles.rules
        ).forEach { (name, config) ->
            if (config.instances <= 0) {
                errors.add("$name verticle instances must be greater than 0")
            }
            if (config.workerPoolSize <= 0) {
                errors.add("$name verticle worker pool size must be greater than 0")
            }
        }

        // Performance recommendations
        if (verticles.connection.instances > Runtime.getRuntime().availableProcessors() * 2) {
            warnings.add("Connection verticle instances (${verticles.connection.instances}) exceeds recommended limit (${Runtime.getRuntime().availableProcessors() * 2})")
        }
    }

    private fun validateMqttConfig(mqtt: MqttServerConfig, errors: MutableList<String>, warnings: MutableList<String>) {
        if (mqtt.maxConnections <= 0) {
            errors.add("mqtt.maxConnections must be greater than 0")
        }

        if (mqtt.maxTopicAlias !in 0..65_535) {
            errors.add("mqtt.maxTopicAlias must be between 0 and 65535")
        }

        // Validate TCP configuration
        if (mqtt.tcp.port <= 0 || mqtt.tcp.port > 65535) {
            errors.add("MQTT TCP port must be between 1 and 65535")
        }

        // Validate WebSocket configuration
        if (mqtt.websocket.port <= 0 || mqtt.websocket.port > 65535) {
            errors.add("MQTT WebSocket port must be between 1 and 65535")
        }

        errors.addAll(mqtt.websocket.validationErrors())

        // Validate message size
        if (mqtt.maxMessageSize <= 0) {
            errors.add("Max message size must be greater than 0")
        }

        if (mqtt.maxMessageSize > 1 * 1024 * 1024) { // 1MB
            warnings.add("Max message size (${mqtt.maxMessageSize}) is very large and may impact performance")
        }

        // Validate Keep Alive
        if (mqtt.keepAliveTimeout <= 0) {
            errors.add("Keep alive timeout must be greater than 0")
        }

        // Validate client ID length
        if (mqtt.maxClientIdLength <= 0) {
            errors.add("Max client ID length must be greater than 0")
        }

        if (mqtt.connectionTimeout <= 0) {
            errors.add("mqtt.connectionTimeout must be greater than 0")
        }

        if (mqtt.maxReceivePending !in 1..65_535) {
            errors.add("mqtt.maxReceivePending must be between 1 and 65535")
        }

        if (mqtt.subscriptionQuota <= 0) {
            errors.add("mqtt.subscriptionQuota must be greater than 0")
        }

        if (mqtt.rateLimit.enabled) {
            if (mqtt.rateLimit.maxMessagesPerSecond <= 0) {
                errors.add("mqtt.rateLimit.maxMessagesPerSecond must be greater than 0")
            }
            if (mqtt.rateLimit.rejectThreshold < 0) {
                errors.add("mqtt.rateLimit.rejectThreshold must not be negative")
            }
        }
    }

    private fun validateApiConfig(api: ApiConfig, errors: MutableList<String>, warnings: MutableList<String>) {
        if (api.port <= 0 || api.port > 65535) {
            errors.add("API port must be between 1 and 65535")
        }

        // Validate JWT configuration
        errors.addAll(api.jwt.validationErrors())

        if (api.jwt.secret.length < 32) {
            warnings.add("JWT secret should be at least 32 characters for security")
        }

        // Validate CORS configuration
        if (api.cors.enabled && api.cors.allowedOrigins.contains("*")) {
            warnings.add("CORS allows all origins (*), consider restricting for production")
        }

        if (api.cors.enabled && api.cors.allowCredentials && api.cors.allowedOrigins.contains("*")) {
            errors.add("CORS cannot allow credentials with wildcard origin (*)")
        }

        // Validate rate limiting
        errors.addAll(api.rateLimit.validationErrors())
    }

    private fun validateMetricsConfig(metrics: MetricsConfig, errors: MutableList<String>, warnings: MutableList<String>) {
        if (metrics.enabled) {
            if (metrics.port <= 0 || metrics.port > 65535) {
                errors.add("Metrics port must be between 1 and 65535")
            }

            if (metrics.registries.isEmpty()) {
                warnings.add("No metrics registries configured")
            }
        }
    }

    private fun validateTracingConfig(tracing: TracingConfig, errors: MutableList<String>, warnings: MutableList<String>) {
        if (tracing.enabled) {
            if (tracing.serviceName.isBlank()) {
                errors.add("Tracing service name cannot be empty")
            }
            if (tracing.endpoint.isBlank()) {
                errors.add("Tracing endpoint cannot be empty")
            }
            if (tracing.sampleRate < 0.0 || tracing.sampleRate > 1.0) {
                errors.add("Tracing sample rate must be between 0.0 and 1.0")
            }
        }
    }

    private fun validateIgniteConfig(ignite: IgniteConfig, errors: MutableList<String>, warnings: MutableList<String>) {
        if (ignite.instanceName.isBlank()) {
            errors.add("Ignite instance name cannot be empty")
        }

        // Validate data storage configuration
        val dataStorage = ignite.dataStorageConfiguration.defaultDataRegionConfiguration
        if (dataStorage.initialSize <= 0) {
            errors.add("Ignite initial size must be greater than 0")
        }

        if (dataStorage.maxSize <= dataStorage.initialSize) {
            errors.add("Ignite max size must be greater than initial size")
        }

        // Validate cache configuration
        ignite.cacheConfiguration.let { caches ->
            if (caches.sessions.backups < 0) {
                errors.add("Sessions cache backups cannot be negative")
            }

            caches.sessions.evictionPolicy?.maxSize
                ?.takeIf { it <= 0 }
                .let { warnings.add("Sessions cache max size should be greater than 0") }
        }

        validateWalConfig(ignite.dataStorageConfiguration, errors)
    }

    private fun validateCacheNames(caches: CacheConfigurations, path: String, errors: MutableList<String>) {
        val expected = listOf(
            CacheName.CLIENTS to caches.clients.name,
            CacheName.SESSIONS to caches.sessions.name,
            CacheName.SUBSCRIPTIONS to caches.subscriptions.name,
            CacheName.INFLIGHT_MESSAGES to caches.inflightMessages.name,
            CacheName.LOGIN_AUTH to caches.loginAuth.name,
            CacheName.PUBLISH_ACL to caches.publishAcl.name,
            CacheName.SUBSCRIBE_ACL to caches.subscribeAcl.name,
            CacheName.RULES to caches.rules.name,
            CacheName.ACTION_CONFIGS to caches.actionConfigs.name,
            CacheName.CONNECTOR_CONFIGS to caches.connectorConfigs.name
        )
        expected.forEach { (expectedName, actualName) ->
            // Ignite cache lookup is case-sensitive; listeners use these exact names.
            if (expectedName != actualName) {
                errors.add("$path cache name mismatch: expected $expectedName but configured $actualName")
            }
        }
        val protectedCaches = listOf(
            Triple("ownedSessions.headers", CacheName.SESSION_HEADERS_V2, caches.ownedSessions.headers),
            Triple("ownedSessions.subscriptions", CacheName.SESSION_SUBSCRIPTIONS_V2, caches.ownedSessions.subscriptions),
            Triple("ownedSessions.inflight", CacheName.SESSION_INFLIGHT_V2, caches.ownedSessions.inflight),
            Triple("ownedSessions.cleanup", CacheName.SESSION_CLEANUP_V2, caches.ownedSessions.cleanup),
            Triple("ownedSessions.publications", CacheName.PUBLICATIONS_V1, caches.ownedSessions.publications),
            Triple("ownedSessions.receipts", CacheName.INBOUND_QOS2_RECEIPTS_V1, caches.ownedSessions.receipts),
            Triple("retainedMessages", CacheName.RETAINED_MESSAGES, caches.retainedMessages),
            Triple("publishAcl", CacheName.PUBLISH_ACL, caches.publishAcl),
            Triple("subscribeAcl", CacheName.SUBSCRIBE_ACL, caches.subscribeAcl),
            Triple("rules", CacheName.RULES, caches.rules),
            Triple("actionConfigs", CacheName.ACTION_CONFIGS, caches.actionConfigs),
            Triple("connectorConfigs", CacheName.CONNECTOR_CONFIGS, caches.connectorConfigs)
        )
        protectedCaches.forEach { (field, name, cache) ->
            val cachePath = "$path.$field"
            if (cache.name != name) errors.add("$cachePath.name must be $name")
            if (cache.atomicityMode != "TRANSACTIONAL") errors.add("$cachePath.atomicityMode must be TRANSACTIONAL")
            if (cache.writeSynchronizationMode != "FULL_SYNC") errors.add("$cachePath.writeSynchronizationMode must be FULL_SYNC")
            if (cache.cacheMode !in setOf("PARTITIONED", "REPLICATED")) {
                errors.add("$cachePath.cacheMode must be PARTITIONED or REPLICATED")
            }
            if (cache.backups < 0) errors.add("$cachePath.backups cannot be negative")
            if (cache.expiryPolicy != null) errors.add("$cachePath.expiryPolicy must be absent")
            if (cache.evictionPolicy != null) errors.add("$cachePath.evictionPolicy must be absent")
            if (field in setOf("ownedSessions.publications", "ownedSessions.receipts", "ownedSessions.inflight", "retainedMessages")) {
                val header = caches.ownedSessions.headers
                if (cache.cacheMode != header.cacheMode) {
                    errors.add("$cachePath.cacheMode must match $path.ownedSessions.headers.cacheMode")
                }
                if (cache.backups != header.backups) {
                    errors.add("$cachePath.backups must match $path.ownedSessions.headers.backups")
                }
            }
        }
        val configQuotaCaches = listOf(
            "publishAcl" to caches.publishAcl,
            "subscribeAcl" to caches.subscribeAcl,
            "rules" to caches.rules,
            "actionConfigs" to caches.actionConfigs,
            "connectorConfigs" to caches.connectorConfigs
        )
        val configQuotaLeader = caches.publishAcl
        configQuotaCaches.drop(1).forEach { (field, cache) ->
            val cachePath = "$path.$field"
            if (cache.cacheMode != configQuotaLeader.cacheMode) {
                errors.add("$cachePath.cacheMode must match $path.publishAcl.cacheMode")
            }
            if (cache.backups != configQuotaLeader.backups) {
                errors.add("$cachePath.backups must match $path.publishAcl.backups")
            }
        }
        val capacity = caches.ownedSessions.publicationCapacity
        if (caches.ownedSessions.maxOutboundBytesPerSession <= 0) {
            errors.add("$path.ownedSessions.maxOutboundBytesPerSession must be greater than 0")
        }
        listOf("maxPendingPublications" to capacity.maxPendingPublications,
            "maxPendingBytes" to capacity.maxPendingBytes,
            "maxReceiptSlots" to capacity.maxReceiptSlots,
            "maxCompletedWillMarkers" to capacity.maxCompletedWillMarkers,
            "maxDeliveryPlanBytes" to capacity.maxDeliveryPlanBytes,
            "maxDeliveryTargetSlots" to capacity.maxDeliveryTargetSlots).forEach { (field, value) ->
            if (value <= 0) errors.add("$path.ownedSessions.publicationCapacity.$field must be greater than 0")
        }
        val protectedNamesNotInExpected = protectedCaches
            .filter { it.first.startsWith("ownedSessions.") || it.first == "retainedMessages" }
            .map { it.third.name }
        (expected.map { it.second } + protectedNamesNotInExpected).groupingBy { it }.eachCount().filterValues { it > 1 }.keys.forEach { name ->
            errors.add("$path cache name must be unique: $name")
        }
    }

    /**
     * 校验 Ignite WAL 参数。
     * Ignite 对这些参数有硬性约束，越界会在启动时抛出 StorageException，因此提前拦截。
     */
    private fun validateWalConfig(dataStorage: DataStorageConfig, errors: MutableList<String>) {
        if (dataStorage.defaultDataRegionConfiguration.persistenceEnabled &&
            dataStorage.walMode.equals("NONE", ignoreCase = true)) {
            errors.add("Ignite WAL mode NONE cannot be used with persistent storage")
        }

        if (dataStorage.walSegmentSize < MIN_WAL_SEGMENT_SIZE) {
            errors.add("Ignite WAL segment size must be at least 512KB (current: ${dataStorage.walSegmentSize} bytes)")
        }

        if (dataStorage.walSegments <= 1) {
            errors.add("Ignite WAL segments must be greater than 1 (current: ${dataStorage.walSegments})")
        }

        if (dataStorage.maxWalArchiveSize <= 0 && dataStorage.maxWalArchiveSize != UNLIMITED_WAL_ARCHIVE) {
            errors.add("Ignite max WAL archive size must be positive or -1 for unlimited (current: ${dataStorage.maxWalArchiveSize})")
        }
    }

    private fun validateSecurityConfig(security: MqttAuthConfig, errors: MutableList<String>, warnings: MutableList<String>) {
        if (security.authentication.providers.isEmpty()) {
            warnings.add("No authentication providers configured")
        }

        security.authentication.providers.forEachIndexed { providerIndex, provider ->
            when (provider.type) {
                "memory" -> {
                    val users = provider.config["users"] as? List<*>
                    if (users.isNullOrEmpty()) {
                        warnings.add("Memory authentication provider has no users configured")
                    }
                    for ((userIndex, entry) in users.orEmpty().withIndex()) {
                        val values = when (entry) {
                            is Map<*, *> -> entry
                            is JsonObject -> entry.map
                            else -> continue
                        }
                        if (values.containsKey("roles")) {
                            runCatching { UserRoles.parse(values["roles"]) }.onFailure {
                                errors.add("security.authentication.providers[$providerIndex].config.users[$userIndex].roles: ${it.message}")
                            }
                        }
                    }
                }
                "database" -> {
                    val jdbcUrl = provider.config["jdbcUrl"] as? String
                    if (jdbcUrl.isNullOrBlank()) {
                        errors.add("Database authentication provider missing JDBC URL")
                    }
                }
                "ldap" -> {
                    val url = provider.config["url"] as? String
                    if (url.isNullOrBlank()) {
                        errors.add("LDAP authentication provider missing URL")
                    }
                }
            }
        }

        if (security.authorization.enabled && security.authorization.rules.isEmpty()) {
            warnings.add("Authorization is enabled but no rules are configured")
        }
    }

    private fun validateIntegrationsConfig(integrations: IntegrationsConfig, errors: MutableList<String>, warnings: MutableList<String>) {
        // Validate Kafka integration
        if (integrations.kafka.enabled) {
            if (integrations.kafka.bootstrapServers.isBlank()) {
                errors.add("Kafka bootstrap servers cannot be empty when Kafka is enabled")
            }
        }

        // Validate database integration
        if (integrations.database.enabled) {
            if (integrations.database.url.isBlank()) {
                errors.add("Database URL cannot be empty when database is enabled")
            }
            if (integrations.database.maxPoolSize <= 0) {
                errors.add("Database max pool size must be greater than 0")
            }
        }

        // Validate Redis integration
        if (integrations.redis.enabled) {
            if (integrations.redis.host.isBlank()) {
                errors.add("Redis host cannot be empty when Redis is enabled")
            }
            if (integrations.redis.port <= 0 || integrations.redis.port > 65535) {
                errors.add("Redis port must be between 1 and 65535")
            }
        }
    }

    private fun validatePortConflicts(config: TaiyiConfig, errors: MutableList<String>) {
        val ports = mutableListOf<Pair<Int, String>>()

        // Collect all ports
        ports.add(config.mqtt.tcp.port to "MQTT TCP")
        ports.add(config.mqtt.websocket.port to "MQTT WebSocket")
        ports.add(config.api.port to "API")
        ports.add(config.metrics.port to "Metrics")
        ports.add(config.vertx.eventBus.port to "Cluster")

        // Check for duplicates
        ports.groupBy { it.first }
            .filterValues { it.size > 1 }
            .forEach { (port, entries) ->
                val services = entries.map { it.second }.joinToString(", ")
                errors.add("Port conflict: port $port is used by multiple services: $services")
            }
    }
}

/**
 * Validation result
 */
data class ValidationResult(
    val errors: List<String>,
    val warnings: List<String>
) {
    val isValid: Boolean get() = errors.isEmpty()

    fun logResults(logger: org.slf4j.Logger) {
        if (errors.isNotEmpty()) {
            logger.error("Configuration validation errors:")
            errors.forEach { logger.error("  - $it") }
        }

        if (warnings.isNotEmpty()) {
            logger.warn("Configuration validation warnings:")
            warnings.forEach { logger.warn("  - $it") }
        }

        if (isValid && warnings.isEmpty()) {
            logger.info("Configuration validation passed")
        }
    }
}
