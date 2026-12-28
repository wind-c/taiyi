package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.common.TimeConstant.STORAGE_ACCESS_TIMEOUT
import com.wind.taiyi.storage.CacheName
import org.apache.ignite.Ignite
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.cache.QueryEntity
import org.apache.ignite.cache.QueryIndex
import org.apache.ignite.cache.CachePeekMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.LoginAuthStorage
import org.apache.ignite.IgniteCache
import org.slf4j.LoggerFactory
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import javax.cache.CacheException
import javax.cache.expiry.Duration
import javax.cache.processor.EntryProcessor
import javax.cache.processor.MutableEntry
import java.io.Serializable

class IgniteLoginAuthStorage(
    private val ignite: Ignite,
    private val cacheConfig: CacheConfig
): LoginAuthStorage {
    private val logger = LoggerFactory.getLogger(IgniteLoginAuthStorage::class.java)
    private val tableName = CacheName.LOGIN_AUTH.uppercase()
    val cache: IgniteCache<String, LoginAuthRecord> = run {
      validateDeclaredConfig(cacheConfig)
      val cacheConfiguration = createCacheConfiguration(cacheConfig)
      ignite.getOrCreateCache(cacheConfiguration).also { existing ->
          validateExistingCache(existing, cacheConfiguration.javaClass)
      }
    }
    // Shared with every ordinary save/seed. Closing an IgniteLock deletes the cluster lock.
    private val creationLock = ignite.reentrantLock("${cacheConfig.name}:user-creation", true, true, true)

    override fun saveUser(user: LoginAuthRecord) = withCreationLock {
        val id = user.id?: UUID.randomUUID().toString()
        try {
            cache.get(id)?.let {
                user.createdAt = it.createdAt
            }
            cache.put(id, user)
        } catch (e: CacheException) {
            logger.error("User: $id - Error saving client auth info", e)
            throw e
        }
    }

    override fun createBootstrapUserIfEmpty(user: LoginAuthRecord): Boolean = withCreationLock {
        if (cache.sizeLong(CachePeekMode.PRIMARY) != 0L) return@withCreationLock false
        // One stable key is the final guard against concurrent bootstrap writes. Do not
        // retry a CAS whose commit outcome is unknown after a topology/network failure.
        cache.withNoRetries().putIfAbsent(BOOTSTRAP_USER_ID, user.copy(id = BOOTSTRAP_USER_ID))
    }

    override fun createConfiguredUserIfAbsent(user: LoginAuthRecord): Boolean = withCreationLock {
        val sql = "SELECT id FROM $tableName WHERE username = ? LIMIT 1"
        val exists = cache.query(SqlFieldsQuery(sql).setArgs(user.username)).use { it.all.isNotEmpty() }
        if (exists) return@withCreationLock false
        // A deterministic key also guards a delayed commit after an unknown outcome.
        val id = "taiyi-configured-user:${user.username}"
        cache.withNoRetries().putIfAbsent(id, user.copy(id = id))
    }

    private fun <T> withCreationLock(operation: () -> T): T {
        if (!creationLock.tryLock(STORAGE_ACCESS_TIMEOUT, TimeUnit.MILLISECONDS)) {
            throw TimeoutException("Timed out waiting for user creation lock")
        }
        return try {
            operation()
        } finally {
            creationLock.unlock()
        }
    }

    companion object {
        private const val BOOTSTRAP_USER_ID = "taiyi-bootstrap-admin"

        internal fun requireReady(ignite: Ignite, cacheConfig: CacheConfig) {
            validateDeclaredConfig(cacheConfig)
            ignite.cache<String, LoginAuthRecord>(cacheConfig.name)?.let { existing ->
                @Suppress("UNCHECKED_CAST")
                val cfgClass = CacheConfiguration::class.java as Class<CacheConfiguration<String, LoginAuthRecord>>
                validateExistingCache(existing, cfgClass)
            }
        }

        internal fun createCacheConfiguration(cacheConfig: CacheConfig): CacheConfiguration<String, LoginAuthRecord> {
            return CacheConfiguration<String, LoginAuthRecord>(CacheName.LOGIN_AUTH).apply {
                queryEntities = listOf(
                    QueryEntity(String::class.java, LoginAuthRecord::class.java).apply {
                        tableName = CacheName.LOGIN_AUTH.uppercase()
                        keyFieldName = "id"
                        fields = linkedMapOf(
                            "id" to String::class.java.name,
                            "username" to String::class.java.name,
                            "password" to String::class.java.name,
                            "isActive" to Boolean::class.java.name,
                            "createdAt" to Long::class.java.name,
                            "lastLoginAt" to Long::class.java.name
                        )
                        indexes = listOf(
                            QueryIndex("username"),
                            QueryIndex("isActive")
                        )
                    }
                )
                IgniteConfigurator.applyCacheExternalConfiguration(this, cacheConfig)
            }
        }

        private fun validateDeclaredConfig(cacheConfig: CacheConfig) {
            require(cacheConfig.writeSynchronizationMode == "FULL_SYNC") {
                "LOGIN_AUTH requires FULL_SYNC write synchronization"
            }
            require(cacheConfig.expiryPolicy == null || cacheConfig.expiryPolicy.type == "ETERNAL") {
                "LOGIN_AUTH user records must not expire"
            }
        }

        private fun validateExistingCache(
            existing: IgniteCache<String, LoginAuthRecord>,
            cfgClass: Class<CacheConfiguration<String, LoginAuthRecord>>
        ) {
            val actual = existing.getConfiguration(cfgClass)
            require(actual.writeSynchronizationMode == CacheWriteSynchronizationMode.FULL_SYNC) {
                "Existing LOGIN_AUTH cache requires FULL_SYNC write synchronization"
            }
            val expiry = actual.expiryPolicyFactory?.create()
            require(expiry == null || (expiry.expiryForCreation == Duration.ETERNAL &&
                (expiry.expiryForUpdate == null || expiry.expiryForUpdate == Duration.ETERNAL) &&
                (expiry.expiryForAccess == null || expiry.expiryForAccess == Duration.ETERNAL))) {
                "Existing LOGIN_AUTH user records must not expire"
            }
        }
    }

    override fun getUser(username: String): LoginAuthRecord? {
        val sql = "SELECT id, _val FROM $tableName WHERE username = ? AND isActive = true LIMIT 2"
        return cache.query(SqlFieldsQuery(sql).setArgs(username)).use { cursor ->
            val rows = cursor.all
            if (rows.size > 1) throw CacheException("Duplicate active login username")
            rows.firstOrNull()?.let(::toRecord)
        }
    }

    override fun getUserById(id: String): LoginAuthRecord? =
        cache.get(id)?.takeIf { it.isActive }?.copy(id = id)

    override fun updateRoles(expected: LoginAuthRecord, roles: Set<String>): Boolean {
        val id = expected.id ?: return false
        if (!expected.isActive) return false
        return cache.withNoRetries().invoke(id, UpdateRolesProcessor(expected.username, roles.toSet()))
    }

    private class UpdateRolesProcessor(
        private val username: String,
        private val roles: Set<String>
    ) : EntryProcessor<String, LoginAuthRecord, Boolean>, Serializable {
        override fun process(entry: MutableEntry<String, LoginAuthRecord>, arguments: Array<out Any?>?): Boolean {
            val current = entry.value ?: return false
            if (!current.isActive || current.username != username) return false
            entry.setValue(current.copy(roles = roles))
            return true
        }
    }

    private fun toRecord(row: List<*>): LoginAuthRecord =
        (row[1] as LoginAuthRecord).copy(id = row[0] as String)

    override fun updateLastLogin(username: String) {
        val sql = "UPDATE $tableName SET lastLoginAt = ? WHERE username = ?"
        cache.query(SqlFieldsQuery(sql).setArgs(System.currentTimeMillis(), username)).all
    }

    override fun updatePassword(username: String, newPassword: String) {
        val sql = "UPDATE $tableName SET password = ? WHERE username = ?"
        cache.query(SqlFieldsQuery(sql).setArgs(newPassword, username)).all
    }

    override fun replacePasswordIfUnchanged(expected: LoginAuthRecord, newPasswordHash: String): Boolean {
        val id = expected.id ?: return false
        if (!expected.isActive) return false
        return cache.withNoRetries().invoke(id,
            ReplacePasswordProcessor(expected.username, expected.password, newPasswordHash))
    }

    private class ReplacePasswordProcessor(
        private val username: String,
        private val expectedPassword: String,
        private val newPassword: String
    ) : EntryProcessor<String, LoginAuthRecord, Boolean>, Serializable {
        // Ignite sends a null argument array for a remote invocation with no arguments.
        override fun process(entry: MutableEntry<String, LoginAuthRecord>, arguments: Array<out Any?>?): Boolean {
            val current = entry.value ?: return false
            if (!current.isActive || current.username != username || current.password != expectedPassword) return false
            entry.setValue(current.copy(password = newPassword))
            return true
        }
    }

    override fun deactivateUser(username: String) {
        val sql = "UPDATE $tableName SET isActive = false WHERE username = ?"
        cache.query(SqlFieldsQuery(sql).setArgs(username)).all
    }

    override fun getAllUsers(): List<LoginAuthRecord> {
        // Roles stay in the value, so pre-RBAC caches need no SQL schema mutation.
        val sql = "SELECT id, _val FROM $tableName"
        return runCatching {
            cache.query(SqlFieldsQuery(sql)).use { cursor ->
                cursor.all.map(::toRecord)
            }
        }.onFailure { logger.error("Error fetching all users", it) }
            .getOrThrow()
    }
}
