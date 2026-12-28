package com.wind.taiyi.exception

enum class StorageQuotaResource(val key: String) {
    RETAINED_MESSAGES("retainedMessages"),
    PUBLISH_ACL("publishAcl"),
    SUBSCRIBE_ACL("subscribeAcl"),
    RULES("rules"),
    ACTION_CONFIGS("actionConfigs"),
    CONNECTOR_CONFIGS("connectorConfigs")
}

enum class StorageQuotaDimension(val key: String) {
    ENTRIES("entries"),
    BYTES("bytes")
}

class StorageQuotaExceededException(
    val resource: StorageQuotaResource,
    val limit: Long,
    val current: Long,
    val requested: Long,
    val dimension: StorageQuotaDimension = StorageQuotaDimension.ENTRIES
) : TaiyiException(
    ErrorCode.STORAGE_QUOTA_EXCEEDED,
    "Storage quota exceeded for ${resource.key} ${dimension.key}: current=$current, requested=$requested, limit=$limit"
)
