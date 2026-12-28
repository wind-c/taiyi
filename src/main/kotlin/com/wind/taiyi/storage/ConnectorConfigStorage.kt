package com.wind.taiyi.storage

import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType

/**
 * Connector 配置存储接口
 *
 * 定义 ConnectorConfig 持久化存储的抽象能力，
 * 支持 Ignite 持久化实现和内存实现互换
 */
interface ConnectorConfigStorage {

    /**
     * 保存 Connector 配置
     */
    fun saveConnectorConfig(config: ConnectorConfig): Boolean

    /**
     * 根据 Connector ID 获取配置
     */
    fun getConnectorConfig(connectorId: String): ConnectorConfig?

    /**
     * 更新 Connector 配置
     */
    fun updateConnectorConfig(connectorId: String, config: ConnectorConfig): Boolean

    /**
     * Replace exactly the configuration that was read. False means it changed or was deleted;
     * storage failures propagate without an unconditional fallback write.
     */
    fun replaceConnectorConfig(expected: ConnectorConfig, replacement: ConnectorConfig): Boolean

    /**
     * 删除 Connector 配置
     */
    fun deleteConnectorConfig(connectorId: String): Boolean

    /**
     * 获取所有 Connector 配置
     * 查询、物化或记录转换失败向调用方传播；空列表仅表示查询成功但无记录。
     */
    fun getAllConnectorConfigs(): List<ConnectorConfig>

    /**
     * 根据连接器类型获取配置列表
     */
    fun getConnectorConfigsByType(type: ConnectorType): List<ConnectorConfig>
}
