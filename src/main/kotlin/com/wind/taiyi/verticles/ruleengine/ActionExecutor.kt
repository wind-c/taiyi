package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.action.Action
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext
import com.wind.taiyi.verticles.ruleengine.strategy.ExecutionStrategy
import com.wind.taiyi.verticles.ruleengine.strategy.SerialFailureStrategy

class ActionExecutor(@Volatile private var strategy: ExecutionStrategy) {
    // 兼容旧调用方的动态切换入口；并发调用应直接传入每次执行独立的 strategy 参数
    fun switchStrategy(newStrategy: ExecutionStrategy) {
        strategy = newStrategy
    }

    // 线程安全执行方法：每次执行显式指定不可变策略，避免并发规则互相覆盖
    suspend fun <T> executeActions(
        context: RuleContext,
        actions: List<Action>,
        strategy: ExecutionStrategy,
        failureStrategy: SerialFailureStrategy = SerialFailureStrategy.ABORT
    ): Result<List<Result<T>>> {
        return strategy.execute(context, actions, failureStrategy)
    }

    // 兼容旧调用签名
    suspend fun <T> executeActions(
        context: RuleContext,
        actions: List<Action>,
        failureStrategy: SerialFailureStrategy = SerialFailureStrategy.ABORT
    ): Result<List<Result<T>>> {
        return strategy.execute(context, actions, failureStrategy)
    }
}
