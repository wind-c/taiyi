package com.wind.taiyi.common

import org.apache.calcite.sql.type.SqlTypeName

object GlobalConstant {
    const val STORAGE = "persistent-storage"
    const val SHARD_KEY_LEVELS = "shard-key-levels"
    const val RUNNING_MODE = "running-mode"
    const val SCHEMA_NAME = "TAIYI"
    const val PAYLOAD_OBJ_NAME = "payload_json"
    // 有效顶层字段类型映射（用于过滤无效变量）
    val TOP_LEVEL_FIELD_TYPES = mapOf(
        "clientid" to SqlTypeName.VARCHAR,
        "topic" to SqlTypeName.VARCHAR,
        "node" to SqlTypeName.VARCHAR,
        "topic_filter" to SqlTypeName.VARCHAR,
        "qos" to SqlTypeName.INTEGER,
        "retain" to SqlTypeName.BOOLEAN,
        "timestamp" to SqlTypeName.BIGINT
    )
}

object ConnProperties {
    const val DEVICE_TYPE = "device_type"
    const val DEVICE_MODEL = "device_model"
    const val FIRMWARE_VERSION = "firmware_version"
}

object ShareData {
    const val LOCAL_MAP_NAME = "local-map"
}

// 时间常量（单位：毫秒）
object TimeConstant {
    const val SESSION_EXPIRY_INTERVAL = 24 * 60 * 60 * 1000 // 24小时
    const val SESSION_SAVE_INTERVAL = 3 * 60 * 1000 // 3分钟 会话保存间隔时间

    const val EVENTBUS_REQUEST_TIMEOUT = 3 * 1000L // 请求超时3秒
    const val STORAGE_ACCESS_TIMEOUT = 3 * 1000L // 存储访问超时3秒

    const val MAX_INFLIGHT_MESSAGES = 100        // 最大飞行消息数（100条）
    const val MESSAGE_EXPIRY_INTERVAL = 10000     // 消息过期时间（10秒），如果消息未设置则使用此值
    const val INFLIGHT_MESSAGE_TIMEOUT = 3000    // 飞行消息超时时间（3秒）
    const val MAX_RETRY_COUNT = 3                // 最大重发次数（3次）
    const val RETRY_TASK_INTERVAL = 1500         // 重发检查任务间隔（1.5秒，高频检查避免漏判）
}

// MQTT 默认配置
object MqttDefaults {
    const val MAX_MESSAGE_SIZE = 1024 * 1024 // 1MB
    const val MAX_TOPIC_ALIAS = 10
    const val RECEIVE_MAXIMUM = 10
    const val SUBSCRIPTION_QUOTA = 100
    const val KEEP_ALIVE_TIMEOUT = 60000 // 60秒
    const val MAX_CLIENT_ID_LENGTH = 64
    const val CONNECTION_TIMEOUT = 30000 // 30秒
    const val WILL_MESSAGE_QOS = 1
    const val RESPONSE_INFORMATION = "responses/"
    const val CLIENT_CHANNEL_CAPACITY = 10000
    /**
     * MQTT 服务端 TCP 接收/发送缓冲区大小（字节）。
     *
     * Vert.x 默认使用操作系统默认值（Linux 通常 64KB，在高并发小包场景下偏小，
     * 易导致 TCP 窗口频繁调整、降低吞吐）。这里显式给出较大默认值，
     * 可通过 mqtt.tcp.receiveBufferSize / sendBufferSize 覆盖。
     */
    const val TCP_RECEIVE_BUFFER_SIZE = 256 * 1024
    const val TCP_SEND_BUFFER_SIZE = 256 * 1024
}

