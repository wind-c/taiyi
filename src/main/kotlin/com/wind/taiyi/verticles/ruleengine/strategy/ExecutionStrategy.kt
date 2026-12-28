package com.wind.taiyi.verticles.ruleengine.strategy

import com.wind.taiyi.verticles.ruleengine.action.Action
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext

//定义枚举类，明确前一个动作失败时的处理逻辑
enum class SerialFailureStrategy {
    CONTINUE,  // 失败后继续执行后续动作
    ABORT      // 失败后立即中止执行
}

//执行策略接口,统一串行、并行的执行入口
interface ExecutionStrategy {
    /**
     * 执行动作链
     * @param context 第一个动作的入参
     * @param actions 动作列表
     * @param failureStrategy 串行失败策略（仅串行生效）
     * @return 最后一个动作的输出结果，或失败时的异常信息
     */
    suspend fun <T> execute(
        context: RuleContext,
        actions: List<Action>,
        failureStrategy: SerialFailureStrategy = SerialFailureStrategy.ABORT
    ): Result<List<Result<T>>>
}
