package com.wind.taiyi.common

import java.util.concurrent.ConcurrentHashMap

//定义全局静态容器
object GlobalContainer {
    // 线程安全的存储结构（适合多线程访问）
    private val storage = ConcurrentHashMap<String, Any>()

    fun put(key: String, value: Any) {
        storage[key] = value
    }

    fun <T> get(key: String): T? {
        @Suppress("UNCHECKED_CAST")
        return storage[key] as T?
    }
}
