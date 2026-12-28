package com.wind.taiyi.verticles.ruleengine.action

import com.wind.taiyi.verticles.ruleengine.BaseConfig
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext

// 动作类型枚举（转发、过滤、转换等）
enum class ActionType {
    MESSAGE_FORWARD, MESSAGE_TRANSFORM, BATCH_SEND
}

// 动作接口
interface Action {
    val type: ActionType
    val config: ActionConfig

    /**
     * 执行动作
     * @param context 规则上下文
     * @param previousResult 上一个动作的输出结果
     * @return 当前动作的输出结果
     */
    suspend fun <T> execute(
        context: RuleContext,
        previousResult: Result<T>?
    ): Result<T>
}

// 动作配置
class ActionConfig(
    id: String,
    name: String,
    val type: ActionType,
    val connectorId: String,  // 关联的数据源 ID（解耦核心：只存 ID，不存对象）
    val actionParams: Map<String, String>,  // 动作参数（如消息转换模板）
    val retry: RetryConfig? = RetryConfig(), // 重试配置（独立配置更灵活）
    val executionMode: ExecutionMode, // 执行模式（并行、顺序）
    val enabled: Boolean = true
) : BaseConfig(id, name)

// 重试配置（独立抽取，适配不同 Action 需求）
data class RetryConfig(
    val maxAttempts: Int = 3,    // 最大重试次数
    val initialDelayMs: Long = 1000, // 初始延迟
    val delayMultiplier: Double = 2.0 // 延迟倍数（指数退避）
)

// 动作执行模式
enum class ExecutionMode {
    PARALLEL,    // 并行执行
    SEQUENTIAL   // 顺序执行
}