package com.wind.taiyi.storage

object CacheName{
    const val SESSIONS = "SESSIONS"
    const val SUBSCRIPTIONS = "SUBSCRIPTIONS"
    const val RETAINED_MESSAGES = "RETAINED_MESSAGES"
    const val RETAINED_QUOTA_V1 = "RETAINED_QUOTA_V1"
    const val CONFIG_QUOTA_V1 = "CONFIG_QUOTA_V1"
    const val INFLIGHT_MESSAGES = "INFLIGHT_MESSAGES"
    const val LOGIN_AUTH = "LOGIN_AUTH"
    const val CLIENTS = "CLIENTS"
    const val PUBLISH_ACL = "PUBLISH_ACL"
    const val SUBSCRIBE_ACL = "SUBSCRIBE_ACL"
    const val RULES = "RULES"
    const val ACTION_CONFIGS = "ACTION_CONFIGS"
    const val CONNECTOR_CONFIGS = "CONNECTOR_CONFIGS"
    const val SESSION_HEADERS_V2 = "SESSION_HEADERS_V2"
    const val SESSION_SUBSCRIPTIONS_V2 = "SESSION_SUBSCRIPTIONS_V2"
    const val SESSION_INFLIGHT_V2 = "SESSION_INFLIGHT_V2"
    const val SESSION_CLEANUP_V2 = "SESSION_CLEANUP_V2"
    const val SESSION_WILLS_V2 = "SESSION_WILLS_V2"
    const val PUBLICATIONS_V1 = "PUBLICATIONS_V1"
    const val INBOUND_QOS2_RECEIPTS_V1 = "INBOUND_QOS2_RECEIPTS_V1"
    /** Durable maintenance control metadata; kept separate from the five business caches. */
    const val SESSION_MIGRATION_V2 = "SESSION_MIGRATION_V2"
}
