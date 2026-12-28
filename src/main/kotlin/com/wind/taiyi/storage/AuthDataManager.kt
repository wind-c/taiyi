package com.wind.taiyi.storage

import com.wind.taiyi.common.TimeConstant.STORAGE_ACCESS_TIMEOUT
import com.wind.taiyi.auth.PasswordHasher
import com.wind.taiyi.auth.CredentialWritePolicy
import com.wind.taiyi.auth.UserRoles
import com.wind.taiyi.config.AuthProviderConfig
import io.vertx.core.json.JsonObject
import com.wind.taiyi.exception.ErrorCode
import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.exception.TaiyiException
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.utils.BlockingTaskRejectedException
import com.wind.taiyi.utils.awaitStorageOperation
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import java.util.concurrent.TimeoutException

class AuthDataManager(val storageManager: StorageManager) {
    private val logger = LoggerFactory.getLogger(AuthDataManager::class.java)

    companion object {
        /** Blocking salted Argon2id encoding; use the storage worker for production calls. */
        fun hashPassword(password: String): String = PasswordHasher.hash(password)
    }

    suspend fun syncConfiguredUsers(providers: List<AuthProviderConfig>): Int {
        var syncedCount = 0
        for (provider in providers) {
            if (provider.type != "memory") continue
            val users = provider.config["users"] as? List<*> ?: continue
            for (entry in users) {
                val values = when (entry) {
                    is Map<*, *> -> entry
                    is JsonObject -> entry.map
                    else -> continue
                }
                val username = values["username"] as? String ?: continue
                val password = values["password"] as? String ?: continue
                if (runCatching {
                    CredentialWritePolicy.requireUsername(username)
                    CredentialWritePolicy.requirePassword(password)
                }.onFailure {
                    logger.warn("Skipping configured user with invalid credentials: {}", it.message)
                }.isFailure) continue
                runCatching {
                    val roles = if (values.containsKey("roles")) UserRoles.parse(values["roles"])
                        else setOf(UserRoles.CLIENT)
                    if (awaitStorageOperation { storageManager.loginAuthStorage.getUser(username) } == null) {
                        val created = withTimeoutOrNull(STORAGE_ACCESS_TIMEOUT) {
                            awaitStorageOperation {
                                storageManager.loginAuthStorage.createConfiguredUserIfAbsent(LoginAuthRecord(
                                    username = username, password = hashPassword(password), roles = roles
                                ))
                            }
                        }
                        if (created == true) syncedCount++
                        if (created == null) logger.warn("Storage access timeout syncing user '{}' from security.yaml", username)
                    }
                }.onFailure {
                    it.rethrowIfCancelledOrOverloaded()
                    logger.warn("Failed to sync user '{}' from security.yaml: {}", username, it.message)
                }
            }
        }
        return syncedCount
    }

    suspend fun bootstrapAdmin(username: String, password: String): Boolean {
        CredentialWritePolicy.requireUsername(username)
        CredentialWritePolicy.requirePassword(password)

        val created = try {
            withTimeoutOrNull(STORAGE_ACCESS_TIMEOUT) {
                awaitStorageOperation {
                    storageManager.loginAuthStorage.createBootstrapUserIfEmpty(
                        LoginAuthRecord(
                            username = username,
                            password = hashPassword(password),
                            isActive = true,
                            roles = setOf(UserRoles.ADMIN)
                        )
                    )
                }
            }
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: Exception) {
            currentCoroutineContext().ensureActive()
            failure.rethrowIfCancelledOrOverloaded()
            if (failure is TimeoutException) {
                throw TaiyiException(ErrorCode.OPERATION_TIMEOUT, "Admin bootstrap timed out", failure)
            }
            throw TaiyiException(ErrorCode.STORAGE_ERROR, "Admin bootstrap storage operation failed", failure)
        }
        return created ?: throw TaiyiException(ErrorCode.OPERATION_TIMEOUT, "Admin bootstrap timed out")
    }

    suspend fun createUser(username: String, password: String, roles: Set<String> = setOf(UserRoles.CLIENT)): Boolean {
        CredentialWritePolicy.requireUsername(username)
        CredentialWritePolicy.requirePassword(password)
        val validatedRoles = UserRoles.parse(roles)
        return storageOperation("user creation: $username") {
            awaitStorageOperation {
                val user = LoginAuthRecord(
                    username = username,
                    password = hashPassword(password),
                    isActive = true,
                    roles = validatedRoles
                )
                storageManager.loginAuthStorage.saveUser(user)
            }
            true
        }
    }

    suspend fun updateUserRoles(expected: LoginAuthRecord, roles: Set<String>): Boolean {
        val validatedRoles = UserRoles.parse(roles)
        return withTimeout(STORAGE_ACCESS_TIMEOUT) {
            awaitStorageOperation { storageManager.loginAuthStorage.updateRoles(expected, validatedRoles) }
        }
    }

    /** Accepts the new plaintext password; only its hash is persisted. */
    suspend fun updateUserPassword(username: String, newPassword: String): Boolean {
        CredentialWritePolicy.requirePassword(newPassword)
        return storageOperation("password update: $username") {
            val user = awaitStorageOperation { storageManager.loginAuthStorage.getUser(username) }
            if (user == null) false
            else {
                updateUserPassword(user, newPassword)
                true
            }
        }
    }

    /** Updates an already resolved user, propagating storage failures to the caller. */
    suspend fun updateUserPassword(user: LoginAuthRecord, newPassword: String) {
        CredentialWritePolicy.requirePassword(newPassword)
        withTimeout(STORAGE_ACCESS_TIMEOUT) {
            awaitStorageOperation {
                storageManager.loginAuthStorage.updatePassword(user.username, hashPassword(newPassword))
            }
        }
    }

    suspend fun deactivateUser(username: String): Boolean =
        storageOperation("user deactivation: $username") {
            val user = awaitStorageOperation { storageManager.loginAuthStorage.getUser(username) }
            if (user == null) false
            else {
                awaitStorageOperation {
                    storageManager.loginAuthStorage.deactivateUser(username)
                }
                true
            }
        }

    suspend fun addPublishAclRule(clientId: String, topicPattern: String, allowed: Boolean): Boolean =
        storageOperation("adding publish ACL rule: $clientId -> $topicPattern") {
            awaitStorageOperation {
                storageManager.publishAclStorage.saveAclRule(PublishAclRule(
                    id = generateRuleId(clientId, topicPattern),
                    clientId = clientId,
                    topicPattern = topicPattern,
                    allowed = allowed
                ))
            }
            true
        }

    suspend fun addSubscribeAclRule(clientId: String, topicPattern: String, allowed: Boolean): Boolean =
        storageOperation("adding subscribe ACL rule: $clientId -> $topicPattern") {
            awaitStorageOperation {
                storageManager.subscribeAclStorage.saveAclRule(SubscribeAclRule(
                    id = generateRuleId(clientId, topicPattern),
                    clientId = clientId,
                    topicPattern = topicPattern,
                    allowed = allowed
                ))
            }
            true
        }

    suspend fun removePublishAclRule(clientId: String, topicPattern: String): Boolean =
        storageOperation("removing publish ACL rule: $clientId -> $topicPattern") {
            awaitStorageOperation { storageManager.publishAclStorage.removeAclRule(clientId, topicPattern) }
        }

    suspend fun removeSubscribeAclRule(clientId: String, topicPattern: String): Boolean =
        storageOperation("removing subscribe ACL rule: $clientId -> $topicPattern") {
            awaitStorageOperation { storageManager.subscribeAclStorage.removeAclRule(clientId, topicPattern) }
        }

    private suspend fun storageOperation(description: String, operation: suspend () -> Boolean): Boolean {
        return try {
            withTimeoutOrNull(STORAGE_ACCESS_TIMEOUT) { operation() } ?: false.also {
                logger.warn("Storage access timeout for $description")
            }
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (rejected: BlockingTaskRejectedException) {
            throw rejected
        } catch (quota: StorageQuotaExceededException) {
            throw quota
        } catch (failure: Exception) {
            // A storage failure racing caller cancellation must not swallow that cancellation.
            currentCoroutineContext().ensureActive()
            failure.rethrowIfCancelledOrOverloaded()
            logger.error("Error during $description", failure)
            false
        }
    }

    private fun generateRuleId(clientId: String, topicPattern: String): String = "$clientId:$topicPattern"
}
