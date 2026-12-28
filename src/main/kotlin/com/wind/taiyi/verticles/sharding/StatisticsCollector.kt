package com.wind.taiyi.verticles.sharding

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory

/**
 * 统计收集器
 * 负责收集和报告系统统计信息
 */
class StatisticsCollector(
  private val coroutineScope: CoroutineScope,
  private val shardingService: ShardingTreeManager,
  private val currentNodeId: String
) {
    private val logger = LoggerFactory.getLogger(StatisticsCollector::class.java)
    private var statisticsJob: Job? = null

    /**
     * 启动统计收集
     */
    fun start() {
        if (statisticsJob?.isActive == true) return
        statisticsJob = coroutineScope.launch {
            while (isActive) {
                delay(60000) // 每分钟收集一次统计
                try {
                    collectAndLogStatistics()
                } catch (e: Exception) {
                    if (e is CancellationException) throw e
                    logger.error("Error collecting statistics", e)
                }
            }
        }
        logger.info("Statistics collector started")
    }

    /**
     * 停止统计收集
     */
    suspend fun stop() {
        statisticsJob?.cancelAndJoin()
        statisticsJob = null
        logger.info("Statistics collector stopped")
    }

    /**
     * 收集并记录统计信息
     */
    private suspend fun collectAndLogStatistics() {
        val shardingStats = shardingService.getStatistics()

        logger.info(
            "Sharding statistics - nodeId: {}, stats: {}",
            currentNodeId,
            shardingStats
        )
    }

    /**
     * 获取当前统计信息
     */
    suspend fun getCurrentStatistics(): Map<String, Any> {
        return mapOf(
            "nodeId" to currentNodeId,
            "sharding" to shardingService.getStatistics(),
            "timestamp" to System.currentTimeMillis()
        )
    }
}
