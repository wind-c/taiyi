package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.ClientStorage
import org.apache.ignite.Ignite
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.QueryIndex
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.slf4j.LoggerFactory

class IgniteClientStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig
): ClientStorage {
    private val logger = LoggerFactory.getLogger(IgniteClientStorage::class.java)
    private val tableName = CacheName.CLIENTS.uppercase()
    val cache: IgniteCache<String, ClientRecord> = run {
        val cacheConfiguration = createCacheConfiguration().apply {
            IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
        }
        ignite.getOrCreateCache(cacheConfiguration)
    }

    private fun createCacheConfiguration(): CacheConfiguration<String, ClientRecord> {
        return CacheConfiguration<String, ClientRecord>(CacheName.CLIENTS).apply {
            queryEntities = listOf(
                QueryEntity(String::class.java, ClientRecord::class.java).apply {
                    tableName = this@IgniteClientStorage.tableName
                    keyFieldName = "id"
                    fields = linkedMapOf(
                        "id" to String::class.java.name,
                        "isConnected" to Boolean::class.java.name,
                        "nodeId" to String::class.java.name,
                        "deviceType" to String::class.java.name,
                        "deviceModel" to String::class.java.name,
                        "firmwareVersion" to String::class.java.name,
                        "lastLoginAt" to Long::class.java.name,
                        "lastLeavedAt" to Long::class.java.name,
                        "createdAt" to Long::class.java.name
                    )

                    fieldsPrecision = mapOf(
                        "id" to 128,
                        "nodeId" to 48,
                        "deviceType" to 32,
                        "deviceModel" to 32,
                        "firmwareVersion" to 16
                    )

                    indexes = listOf(
                        QueryIndex("nodeId"),
                        QueryIndex("isConnected")
                    )
                }
            )
        }

    }

    override fun saveClient(client: ClientRecord): Boolean {
        return try {
            val id = client.id
            cache.get(id)?.let {
                client.createdAt = it.createdAt?: System.currentTimeMillis()
                client.lastLeavedAt = it.lastLeavedAt
            }
            cache.put(id, client)
            true
        } catch (e: IgniteException) {
            logger.error("Client: id - Error saving client info", e)
            false
        }
    }

    override fun getClient(clientId: String): ClientRecord? {
        return try {
            cache.get(clientId)
        } catch (e: IgniteException) {
            logger.error("Client: $clientId - Error getting client info", e)
            throw e
        }
    }

    override fun join(clientId: String): Boolean {
        val sql = "UPDATE $tableName SET isConnected = ?, lastLoginAt = ? WHERE id = ?"
        val result = cache.query(SqlFieldsQuery(sql).setArgs(true, System.currentTimeMillis(), clientId)).all
        return if (result.isNotEmpty()) {
            val updateCount = (result.firstOrNull()?.first() as? Long) ?: 0L
            updateCount > 0
        } else {
            false
        }
    }

    override fun leave(clientId: String): Boolean {
        val sql = "UPDATE $tableName SET isConnected = ?, lastLeavedAt = ? WHERE id = ?"
        val result = cache.query(SqlFieldsQuery(sql).setArgs(false, System.currentTimeMillis(), clientId)).all
        return if (result.isNotEmpty()) {
            val updateCount = (result.firstOrNull()?.first() as? Long) ?: 0L
            updateCount > 0
        } else {
            false
        }
    }

    override fun getAllClients(): List<ClientRecord> {
        val sql = "SELECT * FROM $tableName ORDER BY id"
        return executeQuery(sql)
    }

    private fun executeQuery(sql: String, vararg args: Any): List<ClientRecord> {
        return runCatching {
            val cursor = cache.query(SqlFieldsQuery(sql).setArgs(*args))
            cursor.all.map { row ->
                ClientRecord(
                    id = row[0] as String,
                    isConnected = row[1] as Boolean,
                    nodeId = row[2] as? String,
                    deviceType = row[3] as? String ?: "unknown",
                    deviceModel = row[4] as? String ?: "unknown",
                    firmwareVersion = row[5] as? String ?: "unknown",
                    lastLoginAt = row[6] as Long,
                    lastLeavedAt = row[7] as? Long,
                    createdAt = row[8] as? Long
                )
            }
        }.onFailure { logger.error("Error executing query: $sql", it) }
            .getOrThrow()
    }

}
