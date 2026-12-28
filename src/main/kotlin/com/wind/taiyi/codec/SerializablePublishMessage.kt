package com.wind.taiyi.codec

data class SerializablePublishMessage(
    var targetNodeId: String? = null,
    var subscriberIds: Set<String>? = null,
    val clientId: String,
    val nodeId: String,
    val actualTopic: String?,
    val timestamp: Long,
    val message: JsonPublishMessage
)
