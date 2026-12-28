package com.wind.taiyi.verticles.ruleengine.strategy

import com.wind.taiyi.verticles.ruleengine.action.Action
import com.wind.taiyi.verticles.ruleengine.rule.RuleContext
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope

class ParallelExecutionStrategy : ExecutionStrategy {
    companion object {
        val INSTANCE = ParallelExecutionStrategy()
    }

    @Suppress("UNCHECKED_CAST")
    override suspend fun <T> execute(
        context: RuleContext,
        actions: List<Action>,
        failureStrategy: SerialFailureStrategy
    ): Result<List<Result<T>>> {
        return runCatching {
            coroutineScope {
                // 1. 并行执行所有Action，每个async返回Result<T>（统一返回类型）
                val deferredList = actions.map { action ->
                    async { // 此处无需指定<T>，编译器自动推导为Result<T>
                        action.execute<T>(context, null)
                    }
                }
                // 2. 等待所有异步任务完成，收集所有Action的执行结果
                deferredList.map { it.await() }
            }
        }
    }
}
