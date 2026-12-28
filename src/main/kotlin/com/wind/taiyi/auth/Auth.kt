package com.wind.taiyi.auth

enum class AuthResult(
    val code: Int,  // Numeric code for the authentication result
    val description: String  // Description of the result
) {
    SUCCESS(1, "Successful"),
    UNAUTHORIZED(0, "Unauthorized"),
    PASSWORD_ERROR(-1, "Incorrect password");

    // Get enum instance by numeric code
    companion object {
        fun fromCode(code: Int): AuthResult? {
            return entries.find { it.code == code }
        }
    }
}

interface Auth {
    // 客户端ID是否存在
    suspend fun isClientIdExists(clientId: String): Boolean
    // 用户认证
    suspend fun authenticate(username: String, password: String): AuthResult
    // 发布权限校验
    suspend fun checkPublishPermission(clientId: String, topic: String): Boolean
    // 订阅权限校验
    suspend fun checkSubscribePermission(clientId: String, topicFilter: String): Boolean
}
