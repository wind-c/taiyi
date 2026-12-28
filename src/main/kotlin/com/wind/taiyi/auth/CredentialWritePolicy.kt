package com.wind.taiyi.auth

/** Rules for new plaintext credentials; historical authentication remains compatible. */
object CredentialWritePolicy {
    fun requireUsername(username: String) {
        require(username.isNotBlank() && username.length <= 128 && username.none { it.isISOControl() }) {
            "Username must be nonblank, at most 128 characters, and contain no control characters"
        }
    }

    fun requirePassword(password: String) {
        require(password.isNotBlank() && password.length in 8..1024) {
            "Password must be nonblank and between 8 and 1024 characters"
        }
    }
}
