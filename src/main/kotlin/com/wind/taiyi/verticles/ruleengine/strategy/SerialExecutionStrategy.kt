package com.wind.taiyi.verticles.ruleengine.strategy

import com.wind.taiyi.verticles.ruleengine.action.Action
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext

class SerialExecutionStrategy : ExecutionStrategy {
    companion object {
        val INSTANCE = SerialExecutionStrategy()
    }

    @Suppress("UNCHECKED_CAST")
    override suspend fun <T> execute(
        context: RuleContext,
        actions: List<Action>,
        failureStrategy: SerialFailureStrategy
    ): Result<List<Result<T>>> {
        val allResults = mutableListOf<Result<T>>()
        var previousResult: Result<T>? = null

        for (action in actions) {
            val currentResult = action.execute<T>(context, previousResult)
            allResults.add(currentResult)
            previousResult = currentResult

            // 检查失败策略：ABORT 模式下失败则中止，CONTINUE 模式下继续执行
            if (currentResult.isFailure && failureStrategy == SerialFailureStrategy.ABORT) {
                break
            }
        }
        return Result.success(allResults)
    }
}
