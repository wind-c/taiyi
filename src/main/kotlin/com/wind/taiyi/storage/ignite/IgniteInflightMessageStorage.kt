package com.wind.taiyi.storage.ignite

import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.TimeConstant
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.InflightMessageStorage
import io.netty.handler.codec.mqtt.MqttQoS
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.cache.CacheKeyConfiguration
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.QueryIndex
import org.apache.ignite.cache.QueryIndexType
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.slf4j.LoggerFactory
import java.io.Serializable

class IgniteInflightMessageStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig
): InflightMessageStorage {
    private val logger = LoggerFactory.getLogger(IgniteInflightMessageStorage::class.java)
    private val tableName = CacheName.INFLIGHT_MESSAGES.uppercase()
    val cache: IgniteCache<InflightMessageKey, SerializableInflightMessage> = run {
        val cacheConfiguration = createCacheConfiguration().apply {
            IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
        }
        ignite.getOrCreateCache(cacheConfiguration)
    }

    private fun createCacheConfiguration(): CacheConfiguration<InflightMessageKey, SerializableInflightMessage> {
        return CacheConfiguration<InflightMessageKey, SerializableInflightMessage>(CacheName.INFLIGHT_MESSAGES).apply {
            setKeyConfiguration(CacheKeyConfiguration(InflightMessageKey::class.java.name, "clientId"))
            queryEntities = listOf(
                QueryEntity(InflightMessageKey::class.java, SerializableInflightMessage::class.java).apply {
                    tableName = this@IgniteInflightMessageStorage.tableName
                    keyFieldName = "key"// If not set keyFieldName, the default _key will be used
                    fields = linkedMapOf(
                        "key" to InflightMessageKey::class.java.name,  // Add key field
                        // Fields extracted from the key
                        "clientId" to String::class.java.name,
                        "messageId" to Int::class.java.name,
                        // InflightMessage Fields of the object (adjust according to actual fields)
                        "topic" to String::class.java.name,
                    )
                    keyFields = setOf("clientId", "messageId") // Specify which fields belong to the key.
                    indexes = listOf(
                        QueryIndex("messageId"),
                        QueryIndex(listOf("clientId", "messageId"), QueryIndexType.SORTED) // Composite index covers clientId prefix queries
                    )
                }
            )

        }
    }

    override fun saveInflightMessage(clientId: String, messageId: Int, inflightMessage: InflightMessage): Boolean {
        val key = InflightMessageKey(clientId, messageId)
        return try {
            cache.put(key, SerializableInflightMessage.from(inflightMessage))
            true
        } catch (e: Exception) {
            logger.error("Client: $clientId - Inflight message: $messageId failed to save", e)
            false
        }
    }

    override fun getInflightMessage(clientId: String, messageId: Int): InflightMessage? {
        val key = InflightMessageKey(clientId, messageId)
        return cache.get(key)?.let {
            SerializableInflightMessage.to(it)
        }
    }

    override fun removeInflightMessage(clientId: String, messageId: Int): Boolean {
        val key = InflightMessageKey(clientId, messageId)
        return try {
            // IgniteCache.remove(key) returns true even when key doesn't exist (Ignite-specific behavior).
            // Check existence first, then remove to correctly indicate whether key existed.
            val exists = cache.containsKey(key)
            if (exists) {
                cache.remove(key)
            }
            exists
        } catch (e: IgniteException) {
            logger.error("Client: $clientId - Inflight message: $messageId failed to remove", e)
            false
        }
    }

    override fun getInflightMessagesByClient(clientId: String): List<InflightMessage> {
        val sql = "SELECT _val FROM $tableName WHERE clientId = ? AND messageId > 0"
        return cache.query(SqlFieldsQuery(sql).setArgs(clientId)).use { cursor ->
            cursor.all.map { row ->
                val message = row[0] as SerializableInflightMessage
                SerializableInflightMessage.to(message)
            }
        }
    }

    override fun hasInboundQos2Messages(clientId: String): Boolean {
        val sql = "SELECT 1 FROM $tableName WHERE clientId = ? AND messageId < 0 LIMIT 1"
        return cache.query(SqlFieldsQuery(sql).setArgs(clientId)).use { it.all.isNotEmpty() }
    }

    override fun removeInflightMessagesByClient(clientId: String) {
        val sql = "DELETE FROM $tableName WHERE clientId = ?"
        cache.query(SqlFieldsQuery(sql).setArgs(clientId)).use { it.all }
    }

    override fun removeOutboundInflightMessagesByClient(clientId: String) {
        val sql = "DELETE FROM $tableName WHERE clientId = ? AND messageId > 0"
        cache.query(SqlFieldsQuery(sql).setArgs(clientId)).use { it.all }
    }
}

data class InflightMessageKey(
    val clientId: String,
    val messageId: Int
) : Serializable

data class SerializableInflightMessage(
    val messageId: Int,
    val message: JsonPublishMessage,
    val effectiveQos: MqttQoS,
    val actualTopic: String,
    val expiryInterval: Int = TimeConstant.MESSAGE_EXPIRY_INTERVAL,
    var retryCount: Int = 0, // 已重试次数
    var lastSendAt: Long = System.currentTimeMillis(), // 最后一次发送时间（重试用）
    val createdAt: Long = System.currentTimeMillis(),
    var status: InflightStatus = InflightStatus.PENDING,
    val deliveryIdentity: com.wind.taiyi.storage.PublicationDeliveryIdentity? = null,
    val expiresAtMillis: Long? = null
){
    companion object {
        fun from(message: InflightMessage): SerializableInflightMessage {
            return SerializableInflightMessage(
                messageId = message.messageId,
                message = JsonPublishMessage.from(message.message),
                effectiveQos = message.effectiveQos,
                actualTopic = message.actualTopic,
                expiryInterval = message.expiryInterval,
                retryCount = message.retryCount,
                lastSendAt = message.lastSendAt,
                createdAt = message.createdAt,
                status = message.status,
                deliveryIdentity = message.deliveryIdentity,
                expiresAtMillis = message.expiresAtMillis
            )
        }

        fun to(message: SerializableInflightMessage): InflightMessage {
            return InflightMessage(
                messageId = message.messageId,
                message = message.message.toMqttPublishMessage(),
                effectiveQos = message.effectiveQos,
                actualTopic = message.actualTopic,
                expiryInterval = message.expiryInterval,
                retryCount = message.retryCount,
                lastSendAt = message.lastSendAt,
                createdAt = message.createdAt,
                status = message.status,
                deliveryIdentity = message.deliveryIdentity,
                expiresAtMillis = message.expiresAtMillis,
            )
        }
    }
}
