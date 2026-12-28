package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.CachedSession
import com.wind.taiyi.storage.SessionStorage
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.cache.CacheKeyConfiguration
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.configuration.CacheConfiguration

class IgniteSessionStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig
): SessionStorage {
    private val tableName = CacheName.SESSIONS.uppercase()
    val cache: IgniteCache<String, CachedSession> = run {
        val cacheConfiguration = createCacheConfiguration().apply {
            IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
        }
        ignite.getOrCreateCache(cacheConfiguration)
    }

    private fun createCacheConfiguration(): CacheConfiguration<String, CachedSession> {
        return CacheConfiguration<String, CachedSession>(CacheName.SESSIONS).apply {
            setKeyConfiguration(CacheKeyConfiguration("String", "clientId"))
            queryEntities = listOf(
                QueryEntity(String::class.java, CachedSession::class.java).apply {
                    tableName = this@IgniteSessionStorage.tableName
                    keyFieldName = "key"
                    fields = linkedMapOf(
                        "key" to String::class.java.name
                    )
                }
            )
        }
    }

    override fun saveSession(clientId: String, session: CachedSession) {
        cache.put(clientId, session)
    }

    override fun batchSaveSession(sessions: Map<String, CachedSession>) {
        cache.putAll(sessions)
    }

    override fun getSession(clientId: String): CachedSession? {
        return cache.get(clientId)
    }

    override fun removeSession(clientId: String): Boolean {
        return cache.remove(clientId)
    }

    override fun existsSession(clientId: String): Boolean {
        return cache.containsKey(clientId)
    }

    override fun getAllSessions(): Map<String, CachedSession> {
        return cache.associate { it.key to it.value }
    }
}

