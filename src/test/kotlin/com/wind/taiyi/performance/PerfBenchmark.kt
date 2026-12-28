package com.wind.taiyi.performance

import org.junit.jupiter.api.Assertions.assertTrue

/**
 * 轻量级性能测量工具。
 *
 * 解决既有性能测试的两个方法学问题：
 * 1. kotlin.assert() 默认不生效（需 -ea），退化无法被检测 —— 本工具强制使用 JUnit assertTrue
 * 2. 仅有 println 无断言 —— 本工具强制校验测量结果有效性并输出结构化数据
 */
object PerfBenchmark {

    /**
     * 测量结果。
     * @param name 测量项名称
     * @param ops 实际执行的操作数
     * @param elapsedNanos 耗时（纳秒）
     */
    data class Result(
        val name: String,
        val ops: Int,
        val elapsedNanos: Long
    ) {
        /** 平均每次操作耗时（微秒） */
        val avgMicros: Double get() = elapsedNanos.toDouble() / ops / 1000.0

        /** 每秒操作数 */
        val opsPerSecond: Long
            get() = if (elapsedNanos <= 0) 0L
            else (ops.toDouble() * 1_000_000_000.0 / elapsedNanos).toLong()

        override fun toString(): String =
            String.format("%-40s ops=%-8d avg=%8.3f us  ops/s=%d", name, ops, avgMicros, opsPerSecond)
    }

    /**
     * 执行测量。
     *
     * @param name 测量项名称
     * @param warmup 预热次数（用于 JIT 预热，不计入统计）
     * @param iterations 正式测量次数
     * @param block 被测操作
     */
    fun measure(
        name: String,
        warmup: Int = 1_000,
        iterations: Int = 10_000,
        block: (Int) -> Unit
    ): Result {
        // 预热：让 JIT 完成编译，避免首次执行的解释执行污染数据
        repeat(warmup) { block(it) }

        val start = System.nanoTime()
        repeat(iterations) { block(it) }
        val elapsed = System.nanoTime() - start

        val result = Result(name, iterations, elapsed)

        // 强制断言：确保测量本身有效，而不是"测了个寂寞"
        assertTrue(result.elapsedNanos > 0, "测量 '$name' 耗时必须大于 0，实际为 ${result.elapsedNanos}ns")
        assertTrue(result.avgMicros >= 0.0, "测量 '$name' 的平均耗时必须非负")

        println("[PERF] $result")
        return result
    }

    /**
     * 断言测量结果未超过基线倍数，用于检测性能退化。
     *
     * @param result 测量结果
     * @param baselineMicros 基线平均耗时（微秒）
     * @param maxRegressionFactor 允许的最大退化倍数
     */
    fun assertNotSlowerThan(
        result: Result,
        baselineMicros: Double,
        maxRegressionFactor: Double = 2.0
    ) {
        // 基线为 0 时无法比较，只校验测量有效性
        if (baselineMicros <= 0.0) {
            assertTrue(result.avgMicros >= 0.0, "测量 '${result.name}' 的平均耗时必须非负")
            return
        }

        val factor = result.avgMicros / baselineMicros
        assertTrue(
            factor <= maxRegressionFactor,
            "性能退化：'${result.name}' 耗时 ${"%.3f".format(result.avgMicros)}us，" +
                "超过基线 ${"%.3f".format(baselineMicros)}us 的 ${maxRegressionFactor}x（实际 ${"%.2f".format(factor)}x）"
        )
    }

    /**
     * 生成吞吐量摘要，便于跨版本对比。
     */
    fun summary(results: List<Result>): String = buildString {
        appendLine()
        appendLine("==================== 性能测量汇总 ====================")
        results.forEach { appendLine(it) }
        appendLine("========================================================")
    }
}
