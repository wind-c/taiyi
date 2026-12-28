package com.wind.taiyi.verticles.ruleengine

import com.wind.taiyi.common.GlobalConstant
import io.vertx.core.json.JsonObject

/**
 * 惰性解析 payload JSON 的 SQL 上下文容器。
 *
 * 规则引擎为**每条消息**构造 SQL 上下文，其中 payload_json 需要对 payload
 * 做一次完整 JSON 解析。但 SQL 求值器（SqlExprEvaluator.getVariableValue）
 * 只有在规则真正引用 `payload_json.xxx` 字段时才会去取该键 —— 也就是说，
 * 绝大多数规则并不需要这个解析结果。
 *
 * 这里把解析推迟到第一次真正访问 `payload_json` 时，避免无谓的解析开销与垃圾。
 * 语义与"预先解析好再放入"完全一致：
 * - payload 不是合法 JSON 对象时，键不存在（取值为 null）
 * - payload 为空/空白时，键不存在
 */
class LazyPayloadMap(
    private val delegate: MutableMap<String, Any?>,
    private val payload: String
) : java.util.AbstractMap<String, Any?>() {

    @Volatile
    private var parsed: JsonObject? = null

    @Volatile
    private var parseDone = false

    /** payload JSON 是否已经被解析（供测试与诊断使用） */
    val payloadParsed: Boolean get() = parseDone

    private fun payloadJson(): JsonObject? {
        if (!parseDone) {
            val result = if (payload.isNotBlank()) {
                runCatching { JsonObject(payload) }.getOrNull()
            } else {
                null
            }
            parsed = result
            parseDone = true
        }
        return parsed
    }

    override fun get(key: String): Any? {
        if (key == GlobalConstant.PAYLOAD_OBJ_NAME) return payloadJson()
        return delegate[key]
    }

    override fun containsKey(key: String): Boolean {
        if (key == GlobalConstant.PAYLOAD_OBJ_NAME) return payloadJson() != null
        return delegate.containsKey(key)
    }

    override fun put(key: String, value: Any?): Any? {
        if (key == GlobalConstant.PAYLOAD_OBJ_NAME) {
            parsed = value as? JsonObject
            parseDone = true
            return null
        }
        return delegate.put(key, value)
    }

    override fun remove(key: String): Any? = delegate.remove(key)

    /**
     * 遍历全部条目时才需要 payload_json（此时触发解析）。
     * payload 不是合法 JSON 对象时，该键不出现 —— 与原实现一致。
     */
    override val entries: MutableSet<MutableMap.MutableEntry<String, Any?>>
        get() {
            val all = LinkedHashMap<String, Any?>(delegate)
            payloadJson()?.let { all[GlobalConstant.PAYLOAD_OBJ_NAME] = it }
            return all.entries
        }
}
