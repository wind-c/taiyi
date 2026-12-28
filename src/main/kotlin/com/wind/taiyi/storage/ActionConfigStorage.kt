package com.wind.taiyi.storage

import com.wind.taiyi.verticles.ruleengine.action.ActionConfig

/**
 * Action 配置存储接口
 *
 * 定义 ActionConfig 持久化存储的抽象能力，
 * 支持 Ignite 持久化实现和内存实现互换
 */
interface ActionConfigStorage {

    /**
     * 保存 Action 配置
     */
    fun saveActionConfig(config: ActionConfig): Boolean

    /**
     * 根据 Action ID 获取配置
     */
    fun getActionConfig(actionId: String): ActionConfig?

    /**
     * 更新 Action 配置
     */
    fun updateActionConfig(actionId: String, config: ActionConfig): Boolean

    /**
     * Replace exactly the configuration that was read. False means it changed or was deleted;
     * storage failures propagate without an unconditional fallback write.
     */
    fun replaceActionConfig(expected: ActionConfig, replacement: ActionConfig): Boolean

    /**
     * 删除 Action 配置
     */
    fun deleteActionConfig(actionId: String): Boolean

    /**
     * 获取所有 Action 配置
     * 查询、物化或记录转换失败向调用方传播；空列表仅表示查询成功但无记录。
     */
    fun getAllActionConfigs(): List<ActionConfig>

    /**
     * 根据连接器 ID 获取关联的 Action 配置列表
     */
    fun getActionConfigsByConnectorId(connectorId: String): List<ActionConfig>
}
