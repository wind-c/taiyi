package com.wind.taiyi.verticles.ruleengine.rule

// 规则编译器接口
interface RuleCompiler<T : Rule> {
    fun compile(config: RuleConfig): Rule?
}