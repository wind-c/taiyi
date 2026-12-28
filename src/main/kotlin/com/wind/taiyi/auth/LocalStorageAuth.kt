package com.wind.taiyi.auth

import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.utils.TopicMatcher
import com.wind.taiyi.utils.awaitStorageOperation

class LocalStorageAuth(val storageManager: StorageManager): Auth {
    override suspend fun isClientIdExists(clientId: String): Boolean {
        return true
    }

    override suspend fun authenticate(username: String, password: String): AuthResult =
        checkCredentials(username, password).result

    /** Returns the exact credential record so management tokens can bind its stable identity. */
    suspend fun authenticateUser(username: String, password: String): LoginAuthRecord? =
        checkCredentials(username, password).user

    private data class CredentialCheck(val result: AuthResult, val user: LoginAuthRecord? = null)

    private suspend fun checkCredentials(username: String, password: String): CredentialCheck = awaitStorageOperation {
        val users = storageManager.loginAuthStorage
        val user = users.getUser(username) ?: return@awaitStorageOperation CredentialCheck(AuthResult.UNAUTHORIZED)
        if (!user.isActive) return@awaitStorageOperation CredentialCheck(AuthResult.UNAUTHORIZED)
        if (!PasswordHasher.verify(password, user.password)) return@awaitStorageOperation CredentialCheck(AuthResult.PASSWORD_ERROR)
        if (PasswordHasher.isLegacy(user.password)) {
            val upgraded = PasswordHasher.hash(password)
            if (!users.replacePasswordIfUnchanged(user, upgraded)) {
                // A reset, deactivation or another login won the race. Authorize only
                // against the current record, without overwriting the winner's password.
                val id = user.id ?: return@awaitStorageOperation CredentialCheck(AuthResult.UNAUTHORIZED)
                val current = users.getUserById(id)
                return@awaitStorageOperation when {
                    current == null || !current.isActive || current.username != username -> CredentialCheck(AuthResult.UNAUTHORIZED)
                    PasswordHasher.verify(password, current.password) -> CredentialCheck(AuthResult.SUCCESS, current)
                    else -> CredentialCheck(AuthResult.PASSWORD_ERROR)
                }
            }
        }
        CredentialCheck(AuthResult.SUCCESS, user)
    }

    override suspend fun checkPublishPermission(clientId: String, topic: String): Boolean = awaitStorageOperation {
        // 规则顺序不影响结论（any 语义：存在一条 allowed 且匹配的规则即放行），
        // 因此不再按主题具体度排序 —— 原实现的排序每次都会额外分配列表并执行排序。
        storageManager.publishAclStorage.getSimpleAclRulesByClient(clientId)
            .any{ (pattern, allowed) -> allowed && TopicMatcher.matches(pattern, topic) }
    }

    override suspend fun checkSubscribePermission(clientId: String, topicFilter: String): Boolean = awaitStorageOperation {
        // 同上：any 语义与规则顺序无关，无需排序
        storageManager.subscribeAclStorage.getSimpleAclRulesByClient(clientId)
            .any{ (topicPattern, allowed) -> allowed && TopicMatcher.coversFilter(topicPattern, topicFilter) }
    }
}
