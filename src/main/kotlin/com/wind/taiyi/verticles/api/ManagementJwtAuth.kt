package com.wind.taiyi.verticles.api

import io.vertx.core.Future
import io.vertx.ext.auth.User
import io.vertx.ext.auth.authentication.Credentials
import io.vertx.ext.auth.jwt.JWTAuth

/** Management tokens must expire; malformed credentials remain authentication failures. */
internal class ManagementJwtAuth(private val delegate: JWTAuth) : JWTAuth by delegate {
    override fun authenticate(credentials: Credentials): Future<User> =
        // Vert.x can throw synchronously for malformed claims after signature verification.
        // Return a failed Future so JWTAuthHandler consistently translates them to HTTP 401.
        runCatching { delegate.authenticate(credentials) }
            .getOrElse { Future.failedFuture(it) }
            .compose { user ->
                val claims = user.attributes()
                val validTimes = claims.containsKey("exp") && listOf("exp", "iat", "nbf").all { key ->
                    !claims.containsKey(key) || when (claims.getValue(key)) {
                        is Int, is Long -> true
                        else -> false
                    }
                }
                if (validTimes) Future.succeededFuture(user)
                else Future.failedFuture("JWT time claims must be integer seconds and include expiration")
            }
}
