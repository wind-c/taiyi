package com.wind.taiyi.verticles.ruleengine.connector.producer

import com.wind.taiyi.verticles.ruleengine.connector.ConnectionTestResult
import com.wind.taiyi.verticles.ruleengine.connector.Connector
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import org.apache.camel.CamelContext
import org.springframework.data.redis.connection.RedisPassword
import org.springframework.data.redis.connection.jedis.JedisConnectionFactory
import org.springframework.data.redis.core.RedisTemplate
import org.springframework.data.redis.serializer.StringRedisSerializer
import kotlin.collections.get

class RedisConnector(
    override val config: ConnectorConfig,
    override val camelContext: CamelContext
) : Connector {
    override val type = ConnectorType.REDIS

    private data class ParsedParams(
        val redisRef: String,
        val host: String,
        val port: Int,
        val command: String,
        val key: String,
        val password: String?,
        val database: Int?,
        val field: String?,
        val value: String?,
        val valueField: String?,
        val timeout: Int?
    )
    private val parsedParams: ParsedParams by lazy {
        val redisRef = config.configParams["redisRef"] ?: throw IllegalArgumentException("配置缺失：redisRef参数未配置")
        val host = config.configParams["host"] ?: throw IllegalArgumentException("配置缺失：host参数未配置")
        val port = config.configParams["port"] ?: throw IllegalArgumentException("配置缺失/格式错误：port参数未配置或非数字")
        val command = config.configParams["command"] ?: throw IllegalArgumentException("配置缺失：command参数未配置")
        val key = config.configParams["key"] ?: throw IllegalArgumentException("配置缺失：key参数未配置")

        ParsedParams(
            redisRef = redisRef,
            host = host,
            port = port.toInt(),
            command = command,
            key = key,
            password = config.configParams["password"],
            database = config.configParams["database"]?.toIntOrNull(),
            field = config.configParams["field"],
            value = config.configParams["value"],
            valueField = config.configParams["valueField"],
            timeout = config.configParams["timeout"]?.toIntOrNull()
        )
    }

    private val endpointUri: String by lazy {
        // 使用 spring-redis 方案，符合 Camel Redis 组件标准 [1](#14-0)
        // 必须显式引用 registry 中注册的 RedisTemplate（?redisTemplate=#ref）：
        // 否则 Camel 会自建默认 template —— 忽略配置的 host/port/database，
        // 且默认使用 JdkSerializationRedisSerializer 导致 key 被二进制序列化、外部无法访问。
        "spring-redis://${parsedParams.host}:${parsedParams.port}?redisTemplate=#${parsedParams.redisRef}"
    }

    override fun getCamelEndpointUri(): String {
        // 使用 spring-redis 方案，符合 Camel Redis 组件标准 [1](#14-0)
        return endpointUri
    }

    override fun toDataSourceRef(): String {
        return parsedParams.redisRef
    }

    override fun registerToCamelRegistry() {
        if (camelContext.registry.lookupByName(toDataSourceRef()) == null) {
            val redisTemplate = createRedisTemplate(parsedParams)
            // 注册 RedisTemplate 到注册表，组件会自动查找 [2](#14-1)
            camelContext.registry.bind(toDataSourceRef(), redisTemplate)
        }
    }

    private fun createRedisTemplate(parsedParams: ParsedParams): RedisTemplate<String, Any> {
        // 创建连接工厂
        val connectionFactory = JedisConnectionFactory()

        // 使用正确的配置方式，避免废弃 API [3](#14-2)
        connectionFactory.standaloneConfiguration.apply {
            hostName = parsedParams.host
            port = parsedParams.port
            parsedParams.password?.let { password = RedisPassword.of(it) }
            parsedParams.database?.let { database = it }
        }
        connectionFactory.afterPropertiesSet()

        // 创建 RedisTemplate
        val redisTemplate = RedisTemplate<String, Any>()
        redisTemplate.connectionFactory = connectionFactory
        // 必须显式设置序列化器：默认的 JdkSerializationRedisSerializer 会把 key
        // 序列化为二进制，导致外部工具（redis-cli 等）无法按可读 key 访问。
        redisTemplate.keySerializer = StringRedisSerializer()
        redisTemplate.hashKeySerializer = StringRedisSerializer()
        redisTemplate.valueSerializer = StringRedisSerializer()
        redisTemplate.hashValueSerializer = StringRedisSerializer()
        redisTemplate.afterPropertiesSet()

        return redisTemplate
    }

    override fun testConnection(): ConnectionTestResult {
        return testCamelConnection()
    }

    override fun getTestPayload(): Any {
        return "PING"
    }

    override fun transformMessage(message: Any): Any {
        val command = parsedParams.command.uppercase()

        return when (command) {
            // String commands - key-value format
            "SET", "GETSET", "APPEND" -> {
                when (message) {
                    is Map<*, *> -> listOf(parsedParams.key, extractValue(message))
                    else -> listOf(parsedParams.key, message)
                }
            }

            // Hash commands - key-field-value format
            "HSET", "HSETNX" -> {
                when (message) {
                    is Map<*, *> -> listOf(parsedParams.key, parsedParams.field, extractValue(message))
                    else -> listOf(parsedParams.key, parsedParams.field, message)
                }
            }

            "HMSET" -> {
                when (message) {
                    is Map<*, *> -> listOf(parsedParams.key, message)
                    else -> listOf(parsedParams.key, message)
                }
            }

            // List commands - key-value format
            "RPUSH", "LPUSH", "RPUSHX", "LPUSHX" -> {
                when (message) {
                    is Map<*, *> -> listOf(parsedParams.key, extractValue(message))
                    else -> listOf(parsedParams.key, message)
                }
            }

            // Set commands - key-value format
            "SADD", "SREM" -> {
                when (message) {
                    is Map<*, *> -> listOf(parsedParams.key, extractValue(message))
                    else -> listOf(parsedParams.key, message)
                }
            }

            // Get commands - only need key
            "GET", "HGET", "HGETALL", "LRANGE", "LLEN", "SMEMBERS", "SCARD" -> {
                parsedParams.key
            }

            // Numeric commands - key-value format
            "INCR", "DECR", "INCRBY", "DECRBY", "HINCRBY" -> {
                when (message) {
                    is Map<*, *> -> listOf(parsedParams.key, message["value"] ?: 1)
                    else -> listOf(parsedParams.key, message)
                }
            }

            else -> message
        }
    }

    /**
     * 构建 Camel redis 组件所需的 Exchange Header。
     *
     * Camel 的 redis 组件（spring-redis 端点）只从 Exchange Header 读取
     * key/value/field，不解析 Body —— 因此必须通过 Header 传递参数，
     * 否则会抛出 "non null key required"。
     */
    override fun buildHeaders(message: Any): Map<String, Any> {
        val command = parsedParams.command.uppercase()
        val keyHeader = mapOf(REDIS_HEADER_KEY to parsedParams.key)

        // Camel redis 组件通过 CamelRedis.Command header 的值选择要执行的命令
        val commandHeader = mapOf(REDIS_HEADER_COMMAND to command)

        return when (command) {
            // Hash commands - key-field-value
            "HSET", "HSETNX" -> keyHeader + commandHeader + mapOf(
                REDIS_HEADER_FIELD to (parsedParams.field ?: "field"),
                REDIS_HEADER_VALUE to extractValue(message)
            )

            // Get commands - key only
            "GET", "HGET", "HGETALL", "LRANGE", "LLEN", "SMEMBERS", "SCARD" -> keyHeader + commandHeader

            // HMSET - key + value map
            "HMSET" -> keyHeader + commandHeader +
                mapOf(REDIS_HEADER_VALUE to (message as? Map<*, *> ?: mapOf("value" to message)))

            // All other commands - key + value
            else -> keyHeader + commandHeader + mapOf(REDIS_HEADER_VALUE to extractValue(message))
        }
    }

    /**
     * 提取待写入的值。
     *
     * 优先取 valueField 指定的字段（默认 "value"）；若不存在则回退到 "payload"
     * —— MQTT 事件上下文的默认负载字段名是 payload。
     */
    private fun extractValue(message: Any): Any {
        if (message !is Map<*, *>) return message

        val candidates = listOf(parsedParams.valueField, "value", "payload")
        for (name in candidates) {
            if (name != null && message.containsKey(name)) {
                return message[name] ?: ""
            }
        }
        return message.toString()
    }

    companion object {
        /** Camel redis 组件读取的 Exchange Header 名 */
        private const val REDIS_HEADER_COMMAND = "CamelRedis.Command"
        private const val REDIS_HEADER_KEY = "CamelRedis.Key"
        private const val REDIS_HEADER_FIELD = "CamelRedis.Field"
        private const val REDIS_HEADER_VALUE = "CamelRedis.Value"
    }

}





