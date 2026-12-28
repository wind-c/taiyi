package com.wind.taiyi.verticles.sharding

data class Subscription(
    val topicFilter: String,
    val clientId: String,
    val nodeId: String
)

object ShardingConstants {
    const val TOPIC_FILTER = "topicFilter"
    const val CLIENT_ID = "clientId"
    const val NODE_ID = "nodeId"
    const val SESSION_OWNER = "sessionOwner"
    const val RESULT = "result"
    const val FORWARDED = "forwarded"
    const val REASON = "reason"
}
