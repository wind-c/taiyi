package com.wind.taiyi.auth

import io.vertx.core.json.JsonArray

object UserRoles {
    const val ADMIN = "admin"
    const val CLIENT = "client"

    private val roleName = Regex("[a-z][a-z0-9_-]{0,63}")

    fun parse(value: Any?): Set<String> {
        val values = if (value is JsonArray) value.list else value
        require(values is Collection<*> && values.size <= 16) { "Roles must be an array of at most 16 names" }
        require(values.all { it is String && roleName.matches(it) }) {
            "Role names must be 1-64 lowercase letters, digits, underscores or hyphens, starting with a letter"
        }
        return values.map { it as String }.toSet()
    }
}
