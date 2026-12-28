package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import java.io.Serializable

/** Cluster-wide storage limits, frozen in the quota ledger at startup. */
data class StorageLimits(
    val retainedMessagesMaxEntries: Long = 100_000,
    val retainedMessagesMaxBytes: Long = 256L * 1024 * 1024,
    val publishAclMaxEntries: Long = 100_000,
    val subscribeAclMaxEntries: Long = 100_000,
    val rulesMaxEntries: Long = 10_000,
    val actionConfigsMaxEntries: Long = 10_000,
    val connectorConfigsMaxEntries: Long = 10_000
) : Serializable {
    fun validationErrors(): List<String> = buildList {
        if (retainedMessagesMaxEntries <= 0) add("storageLimits.retainedMessages.maxEntries must be greater than 0")
        if (retainedMessagesMaxBytes <= 0) add("storageLimits.retainedMessages.maxBytes must be greater than 0")
        if (publishAclMaxEntries <= 0) add("storageLimits.publishAcl.maxEntries must be greater than 0")
        if (subscribeAclMaxEntries <= 0) add("storageLimits.subscribeAcl.maxEntries must be greater than 0")
        if (rulesMaxEntries <= 0) add("storageLimits.rules.maxEntries must be greater than 0")
        if (actionConfigsMaxEntries <= 0) add("storageLimits.actionConfigs.maxEntries must be greater than 0")
        if (connectorConfigsMaxEntries <= 0) add("storageLimits.connectorConfigs.maxEntries must be greater than 0")
    }

    companion object {
        fun fromJson(json: JsonObject): StorageLimits {
            val defaults = StorageLimits()
            fun group(name: String): JsonObject {
                val raw = json.getValue(name) ?: return JsonObject()
                require(raw is JsonObject) { "storageLimits.$name must be an object" }
                return raw
            }
            fun read(groupName: String, field: String, default: Long): Long {
                val raw = group(groupName).getValue(field, default)
                require(raw is Byte || raw is Short || raw is Int || raw is Long) {
                    "storageLimits.$groupName.$field must be an integer within the Long range"
                }
                return (raw as Number).toLong()
            }
            return StorageLimits(
                retainedMessagesMaxEntries = read("retainedMessages", "maxEntries", defaults.retainedMessagesMaxEntries),
                retainedMessagesMaxBytes = read("retainedMessages", "maxBytes", defaults.retainedMessagesMaxBytes),
                publishAclMaxEntries = read("publishAcl", "maxEntries", defaults.publishAclMaxEntries),
                subscribeAclMaxEntries = read("subscribeAcl", "maxEntries", defaults.subscribeAclMaxEntries),
                rulesMaxEntries = read("rules", "maxEntries", defaults.rulesMaxEntries),
                actionConfigsMaxEntries = read("actionConfigs", "maxEntries", defaults.actionConfigsMaxEntries),
                connectorConfigsMaxEntries = read("connectorConfigs", "maxEntries", defaults.connectorConfigsMaxEntries)
            )
        }
    }
}
