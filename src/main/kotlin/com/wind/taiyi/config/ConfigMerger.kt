package com.wind.taiyi.config

import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject

/**
 * 配置合并工具类
 */
object ConfigMerger{

    /**
     * 深度合并两个JsonObject
     */
    fun deepMerge(base: JsonObject, override: JsonObject): JsonObject {
        val result = base.copy()

        override.forEach { entry ->
            val key = entry.key
            val value = entry.value

            when {
                !result.containsKey(key) -> {
                    // 基础配置中没有这个key，直接添加
                    result.put(key, value)
                }
                value is JsonObject && result.getValue(key) is JsonObject -> {
                    // 两边都是JsonObject，递归合并
                    val merged = deepMerge(result.getJsonObject(key), value)
                    result.put(key, merged)
                }
                value is JsonArray && result.getValue(key) is JsonArray -> {
                    // 两边都是JsonArray，合并数组
                    val baseArray = result.getJsonArray(key)
                    val overrideArray = value
                    val mergedArray = JsonArray()

                    // 添加基础数组的元素
                    baseArray.forEach { mergedArray.add(it) }

                    // 添加覆盖数组的元素（去重）
                    overrideArray.forEach { item ->
                        if (!baseArray.contains(item)) {
                            mergedArray.add(item)
                        }
                    }

                    result.put(key, mergedArray)
                }
                else -> {
                    // 其他情况直接覆盖
                    result.put(key, value)
                }
            }
        }

        return result
    }
}
