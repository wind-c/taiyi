package com.wind.taiyi.e2e

import java.net.ServerSocket

/**
 * E2E测试集中配置
 * 通过环境变量参数化，提供本地Docker默认值
 */
object E2eTestConfig {
    // MQTT Broker端口（使用偏移端口避免冲突）
    const val MQTT_TCP_PORT = 28830
    const val MQTT_WS_PORT = 28831
    // 服务端和HTTP客户端共用本次测试JVM选择的可用端口，避免固定端口被其他应用占用。
    val API_PORT: Int = ServerSocket(0).use { it.localPort }
    const val MQTT_HOST = "localhost"

    // Kafka配置
    val kafkaBrokers: String = System.getenv("KAFKA_BOOTSTRAP_SERVERS") ?: "localhost:9092"
    const val KAFKA_TOPIC_PREFIX = "taiyi_e2e_"

    // MySQL配置
    val mysqlUrl: String = System.getenv("MYSQL_URL") ?: "jdbc:mysql://localhost:3306/taiyi_e2e?useSSL=false&allowPublicKeyRetrieval=true"
    val mysqlUsername: String = System.getenv("MYSQL_USERNAME") ?: "root"
    val mysqlPassword: String = System.getenv("MYSQL_PASSWORD") ?: "password"

    // PostgreSQL配置
    val postgresUrl: String = System.getenv("POSTGRES_URL") ?: "jdbc:postgresql://localhost:5432/taiyi_e2e"
    val postgresUsername: String = System.getenv("POSTGRES_USERNAME") ?: "postgres"
    val postgresPassword: String = System.getenv("POSTGRES_PASSWORD") ?: "password"

    // Redis配置
    val redisHost: String = System.getenv("REDIS_HOST") ?: "localhost"
    val redisPort: Int = System.getenv("REDIS_PORT")?.toInt() ?: 6379
    val redisPassword: String? = System.getenv("REDIS_PASSWORD")?.takeIf { it.isNotBlank() }
    val redisDatabase: Int = System.getenv("REDIS_DATABASE")?.toInt() ?: 0

    // 超时配置
    const val TEST_TIMEOUT_MS = 30_000L
    const val STARTUP_DELAY_MS = 3_000L
    const val POLL_INTERVAL_MS = 500L

    // 测试节点ID
    const val NODE_ID = "e2e-test-node"
}
