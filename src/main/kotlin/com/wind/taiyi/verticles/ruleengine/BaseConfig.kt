package com.wind.taiyi.verticles.ruleengine

import kotlin.String

// 配置基类：所有可视化配置的对象都继承此基类
abstract class BaseConfig(
    val id: kotlin.String,  // 唯一标识
    val name: String // 配置名称（可视化界面用）
)
