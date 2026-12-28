package com.wind.taiyi.common

import com.googlecode.concurrentlinkedhashmap.ConcurrentLinkedHashMap
import com.wind.taiyi.auth.LocalStorageAuth
import com.wind.taiyi.auth.AuthResult
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.TopicMatcher
import com.wind.taiyi.utils.BlockingTaskRejectedException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.TimeoutCancellationException
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import io.netty.handler.codec.mqtt.MqttConnectReturnCode
import io.vertx.mqtt.MqttEndpoint
import kotlin.text.split

/**
 * Authentication and authorization manager
 * Provides unified management of user authentication, publish permissions, and subscribe permissions based on StorageManager
 * Only caches publish permissions to improve performance, authentication and subscribe permissions query storage directly
 * All storage access operations include timeout control
 */
class AuthManager(
    private val storageManager: StorageManager,
    private val maxClientIdLength: Int = 127
) {
    private val logger = LoggerFactory.getLogger(AuthManager::class.java)

    // Publish permission cache: client-level LRU (maximum 10000 clients)
    // Key: clientId -> Value: topic permission cache for this client (topic -> permission)
    private val publishAclCache: ConcurrentLinkedHashMap<String, ConcurrentHashMap<String, Boolean>> =
        ConcurrentLinkedHashMap.Builder<String, ConcurrentHashMap<String, Boolean>>()
            .maximumWeightedCapacity(10000) // 限制最大客户端数（可根据业务调整）
            .build()

    private val STORAGE_ACCESS_TIMEOUT = TimeConstant.STORAGE_ACCESS_TIMEOUT

    // 每个客户端缓存的 topic 权限条目上限：防止客户端用海量 topic 撑爆 broker 内存
    private val MAX_TOPIC_CACHE_PER_CLIENT = 1024

    // 权限缓存代次：规则变更时递增，用于避免"查询期间发生变更"的竞态
    // （查询读到旧规则后写回缓存，导致失效后仍复用陈旧结论）。
    private val aclCacheGeneration = AtomicLong(0)

    private val localStorageAuth = LocalStorageAuth(storageManager)

    /**
     * Check client ID validity
     */
    fun checkClientId(clientId: String, protocolVersion: Int): Pair<Boolean, MqttConnectReturnCode> {
        val lengthLimit = maxClientIdLength.coerceAtMost(if (protocolVersion == 3) 23 else 127)
        if (clientId.length > lengthLimit) {
            logger.warn("Invalid client ID length: {} exceeds configured maximum {}", clientId.length, lengthLimit)
            return false to getClientIdRejectedCode(protocolVersion)
        }
        // Validate client ID validity
        val (isValid, reason) = TopicMatcher.isValidClientId(clientId)
        return if (isValid) true to MqttConnectReturnCode.CONNECTION_ACCEPTED
            else {
                logger.warn("Invalid client ID: $clientId, $reason")
                false to getClientIdRejectedCode(protocolVersion)
            }
    }

    /**
     * User authentication
     */
    suspend fun authenticateUser(endpoint: MqttEndpoint): Pair<Boolean, MqttConnectReturnCode>  {
        currentCoroutineContext().ensureActive()
        var username = endpoint.auth()?.username
        val password = endpoint.auth()?.password
        val clientId = endpoint.clientIdentifier()
        val protocolVersion = endpoint.protocolVersion()
        // Validate username and password are not empty
        if (username.isNullOrEmpty() || password.isNullOrEmpty()) {
            return false to getBadCredentialsCode(protocolVersion)
        }

        if (protocolVersion == 3) { // MQTT 3.1.1
            // Carry device information through username, e.g., username = "zhang001;temperature_sensor;TS-100;v1.0.1"
            username = username.split(";")[0]
        }

        // Validate user credentials
        return try {
            val authResult = withTimeout(TimeConstant.EVENTBUS_REQUEST_TIMEOUT) {
                localStorageAuth.authenticate(username, password)
            }

            when(authResult) {
                // User does not exist or is not active
                AuthResult.UNAUTHORIZED -> false to getNotAuthorizedCode(protocolVersion)
                // Password does not match
                AuthResult.PASSWORD_ERROR -> false to getBadCredentialsCode(protocolVersion)
                // Authentication successful
                else -> true to MqttConnectReturnCode.CONNECTION_ACCEPTED
            }
        } catch (e: TimeoutCancellationException) {
            currentCoroutineContext().ensureActive()
            logger.warn("Authentication timed out for client $clientId", e)
            false to getServerUnavailableCode(protocolVersion)
        } catch (e: CancellationException) {
            throw e
        } catch (e: BlockingTaskRejectedException) {
            throw e
        } catch (e: Exception) {
            currentCoroutineContext().ensureActive()
            e.rethrowIfCancelledOrOverloaded()
            logger.warn("Authentication failed for client $clientId", e)
            false to getServerUnavailableCode(protocolVersion)
        }
    }

    /**
     * Check publish permission
     */
    suspend fun checkPublishPermission(clientId: String, topic: String): Boolean {
        currentCoroutineContext().ensureActive()
        // First check cache, return result if cache hit
        publishAclCache[clientId]?.get(topic)?.let { return it }

        // 记录查询开始时的缓存代次，查询结束后比对，检测期间是否发生规则变更
        val generation = aclCacheGeneration.get()

        return try {
            withTimeout(STORAGE_ACCESS_TIMEOUT) {
                val allowed = localStorageAuth.checkPublishPermission(clientId, topic)
                // 允许与拒绝结果都缓存：原先只缓存允许结果，导致**每次被拒绝的 publish
                // 都会重跑一次 Ignite SQL 查询**（开启鉴权时的严重热路径开销）。
                // 规则变更时通过 ACL_CACHE_INVALIDATE 事件广播失效。
                // 若查询期间规则发生变更（代次变化），则不写回缓存，避免复用陈旧结论。
                if (aclCacheGeneration.get() == generation) {
                    val cache = publishAclCache.computeIfAbsent(clientId) { ConcurrentHashMap(4) }
                    if (cache.size >= MAX_TOPIC_CACHE_PER_CLIENT) cache.clear()
                    cache[topic] = allowed
                }
                allowed
            }
        } catch (e: TimeoutCancellationException) {
            currentCoroutineContext().ensureActive()
            logger.warn("Storage access timeout for publish permission check: $clientId -> $topic", e)
            false // Deny access on timeout to ensure security
        } catch (e: CancellationException) {
            throw e
        } catch (e: BlockingTaskRejectedException) {
            throw e
        } catch (e: Exception) {
            currentCoroutineContext().ensureActive()
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error checking publish permission: $clientId -> $topic", e)
            false
        }
    }

    /**
     * Check subscribe permission
     */
    suspend fun checkSubscribePermission(clientId: String, topicFilter: String): Boolean {
        currentCoroutineContext().ensureActive()
        return try {
            withTimeout(STORAGE_ACCESS_TIMEOUT) {
                localStorageAuth.checkSubscribePermission(clientId, topicFilter)
            }
        } catch (e: TimeoutCancellationException) {
            currentCoroutineContext().ensureActive()
            logger.warn("Storage access timeout for subscribe permission check: $clientId -> $topicFilter", e)
            false // Deny access on timeout to ensure security
        } catch (e: CancellationException) {
            throw e
        } catch (e: BlockingTaskRejectedException) {
            throw e
        } catch (e: Exception) {
            currentCoroutineContext().ensureActive()
            e.rethrowIfCancelledOrOverloaded()
            logger.error("Error checking subscribe permission: $clientId -> $topicFilter", e)
            false
        }
    }

    /**
     * Clear publish ACL cache
     */
    fun clearPublishAclCache(clientId: String? = null) {
        // 递增代次：使查询期间正在进行的权限查询不再写回缓存
        aclCacheGeneration.incrementAndGet()
        if (clientId != null) {
            publishAclCache.remove(clientId)
            logger.debug("Cleared publish ACL cache for client: $clientId")
        } else {
            publishAclCache.clear()
            logger.debug("Cleared all publish ACL cache")
        }
    }

    // Extract version-related return code mapping functions to reduce duplicate code
    private fun getClientIdRejectedCode(protocolVersion: Int): MqttConnectReturnCode =
        if (protocolVersion == 5) {
            MqttConnectReturnCode.CONNECTION_REFUSED_CLIENT_IDENTIFIER_NOT_VALID
        } else {
            MqttConnectReturnCode.CONNECTION_REFUSED_IDENTIFIER_REJECTED
        }

    private fun getBadCredentialsCode(protocolVersion: Int): MqttConnectReturnCode =
        if (protocolVersion == 5) {
          MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USERNAME_OR_PASSWORD
        } else {
            MqttConnectReturnCode.CONNECTION_REFUSED_BAD_USER_NAME_OR_PASSWORD
        }

    fun getServerUnavailableCode(protocolVersion: Int): MqttConnectReturnCode =
        if (protocolVersion == 5) {
            MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE_5
        } else {
            MqttConnectReturnCode.CONNECTION_REFUSED_SERVER_UNAVAILABLE
        }

    private fun getNotAuthorizedCode(protocolVersion: Int): MqttConnectReturnCode =
      if (protocolVersion == 5) {
          MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED_5
      } else {
          MqttConnectReturnCode.CONNECTION_REFUSED_NOT_AUTHORIZED
      }

    /**
     * Get statistics
     */
    fun getStatistics(): Map<String, Any> {
        return mapOf(
            "publishAclCacheSize" to publishAclCache.size,
            "storageAccessTimeout" to STORAGE_ACCESS_TIMEOUT,
        )
    }
}

data class CachePublishAclRule(
    val topicPattern: String,
    val allowed: Boolean
)
