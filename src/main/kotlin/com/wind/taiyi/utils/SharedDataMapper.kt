package com.wind.taiyi.utils

import io.vertx.core.Vertx
import io.vertx.core.internal.VertxInternal
import io.vertx.kotlin.coroutines.coAwait

object SharedDataMapper {

    private const val DEFAULT_MAP_NAME = "default"

    // 本地映射操作保持不变
    fun <K, V> putLocal(vertx: Vertx, key: K, value: V, mapName: String = DEFAULT_MAP_NAME): V? {
        return vertx.sharedData().getLocalMap<K, V>(mapName).put(key, value)
    }

    fun <K, V> getLocal(vertx: Vertx, key: K, mapName: String = DEFAULT_MAP_NAME): V? {
        return vertx.sharedData().getLocalMap<K, V>(mapName).get(key)
    }

    fun <K, V> removeLocal(vertx: Vertx, key: K, mapName: String = DEFAULT_MAP_NAME): V? {
        return vertx.sharedData().getLocalMap<K, V>(mapName).remove(key)
    }

    // 异步映射操作 - 使用协程优化
    suspend fun <K, V> putAsync(vertx: Vertx, key: K, value: V, mapName: String = DEFAULT_MAP_NAME) {
        val asyncMap = vertx.sharedData().getAsyncMap<K, V>(mapName).coAwait()
        asyncMap.put(key, value).coAwait()
    }

    suspend fun <K, V> getAsync(vertx: Vertx, key: K, mapName: String = DEFAULT_MAP_NAME): V? {
        val asyncMap = vertx.sharedData().getAsyncMap<K, V>(mapName).coAwait()
        return asyncMap.get(key).coAwait()
    }

    suspend fun <K, V> removeAsync(vertx: Vertx, key: K, mapName: String = DEFAULT_MAP_NAME): V? {
        val asyncMap = vertx.sharedData().getAsyncMap<K, V>(mapName).coAwait()
        return asyncMap.remove(key).coAwait()
    }

    fun isClustered(vertx: Vertx): Boolean {
        return (vertx as VertxInternal).clusterManager() != null
    }
}
