package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.verticles.ruleengine.rule.*
import com.wind.taiyi.verticles.ruleengine.script.ScriptRuleCompiler
import com.wind.taiyi.verticles.ruleengine.sql.SqlRuleCompiler
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap

// 规则工厂
object RuleFactory {
    private val logger = LoggerFactory.getLogger(RuleFactory::class.java)
    private val rules = ConcurrentHashMap<EventType, ConcurrentHashMap<String, Rule>>()

    /**
     * 当前已编译注册的规则总数。
     *
     * 所有规则增删（本地 CRUD、Ignite 缓存热更新、启动加载）都汇聚到本对象的
     * create/remove/cleanupAll，因此在此维护计数可保证与实际规则集一致。
     *
     * 用途：发布热路径据此判断是否需要桥接事件到规则引擎 —— 零规则时跳过，
     * 省去每条消息的 JsonObject 构造、payload 字符串化与 EventBus 投递开销
     * （实测约占吞吐 25%）。
     */
    @Volatile
    var ruleCount: Int = 0
        private set
    private val compilers = ConcurrentHashMap<RuleConditionType, RuleCompiler<out Rule>>(mapOf(
        RuleConditionType.SQL to SqlRuleCompiler(),
        RuleConditionType.SCRIPT to ScriptRuleCompiler()
    ))

    fun create(config: RuleConfig): Result<Rule> {
        return runCatching {
            // 获取对应类型的规则编译器（不支持的类型抛异常）
            val compiler = compilers[config.conditionType]
                ?: throw IllegalArgumentException("Unsupported rule type: ${config.conditionType}")
            // 编译规则（编译失败返回null则抛异常，保证后续逻辑执行）
            val rule = compiler.compile(config)
                ?: throw IllegalStateException("Failed to compile rule: ${config.ruleId} (compiler returned null)")

            // 缓存编译后的规则（getOrPut保证事件类型对应的Map存在）
            rules.computeIfAbsent(config.eventType) { ConcurrentHashMap() }[config.ruleId] = rule
            refreshRuleCount()
            // 打印日志，记录编译成功
            logger.info("Compiled rule: $rule")

            // 返回编译好的规则
            rule
        }
    }

    fun register(type: RuleConditionType, compiler: RuleCompiler<out Rule>) {
        compilers[type] = compiler
    }

    fun get(ruleId: String): Rule? {
        return rules.values.firstNotNullOfOrNull { it[ruleId] }
    }

    fun getRulesByEventType(eventType: EventType): List<Rule> {
        return rules[eventType]?.values?.toList() ?: emptyList()
    }

    fun getAllRules(): List<Rule> {
        return rules.values.flatMap { it.values }
    }

    fun remove(ruleId: String) {
        rules.values.forEach { it.remove(ruleId) }
        refreshRuleCount()
    }

    fun cleanupAll() {
        rules.clear()
        refreshRuleCount()
    }

    /**
     * 重新计算规则总数。事件类型数量很少，开销可忽略。
     */
    private fun refreshRuleCount() {
        ruleCount = rules.values.sumOf { it.size }
    }
}


