package com.wind.taiyi.storage

import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.EventType

interface RuleStorage {
    /**
     * 保存规则配置
     */
    fun saveRule(rule: RuleConfig): Boolean

    /**
     * 根据规则ID获取规则配置
     */
    fun getRule(ruleId: String): RuleConfig?

    /**
     * 更新规则配置
     */
    fun updateRule(ruleId: String, rule: RuleConfig): Boolean

    /**
     * 删除规则配置
     */
    fun deleteRule(ruleId: String): Boolean

    /**
     * 启用规则
     */
    fun enableRule(ruleId: String): Boolean

    /**
     * 禁用规则
     */
    fun disableRule(ruleId: String): Boolean

    /**
     * 根据事件类型获取启用的规则列表
     * 查询、物化或记录转换失败向调用方传播；空列表仅表示查询成功但无记录。
     */
    fun getRulesByEventType(eventType: EventType): List<RuleConfig>

    /**
     * 获取所有启用的规则列表
     * 查询、物化或记录转换失败向调用方传播；空列表仅表示查询成功但无记录。
     */
    fun getAllEnabledRules(): List<RuleConfig>

    /**
     * 获取所有规则列表
     * 查询、物化或记录转换失败向调用方传播；空列表仅表示查询成功但无记录。
     */
    fun getAllRules(): List<RuleConfig>
}
