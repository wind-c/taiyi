package com.wind.taiyi.utils

/**
 * MQTT topic matching utility
 * Supports wildcards: + (single level) and # (multi level)
 */
object TopicMatcher {

    /**
     * Check if a topic filter matches a topic name
     * @param filter Topic filter (can contain wildcards)
     * @param topic Topic name (no wildcards)
     * @return true if matches
     */
    fun matches(filter: String, topic: String): Boolean {
        if (filter == topic) return true
        if (topic.startsWith('$') && (filter == "#" || filter == "+" || filter.startsWith("+/"))) return false
        if (filter == "#") return true

        return matchesNoAlloc(filter, topic)
    }

    /**
     * Whether every valid topic selected by [requested] is also selected by [allowed].
     * Subscription ACLs compare two filters; matching the requested filter as a topic
     * would let an allowed '+' authorize a broader '#'. Invalid filters fail closed.
     */
    fun coversFilter(allowed: String, requested: String): Boolean {
        val grant = filterLevels(allowed) ?: return false
        val subscription = filterLevels(requested) ?: return false
        // MQTT root wildcards never select the '$' namespace.
        if (requested.startsWith('$') && (grant[0] == "+" || grant[0] == "#")) return false

        var level = 0
        while (level < grant.size && level < subscription.size) {
            val permitted = grant[level]
            val selected = subscription[level]
            if (permitted == "#") return true
            if (selected == "#") {
                // For '#' and '/#', the zero-level alternative is an invalid empty topic.
                // A remaining '+/#' therefore covers all their valid alternatives.
                val emptyPrefix = level == 0 || (level == 1 && subscription[0].isEmpty())
                return emptyPrefix && permitted == "+" &&
                    level + 2 == grant.size && grant.last() == "#"
            }
            if (permitted != "+" && (selected == "+" || permitted != selected)) return false
            level++
        }
        return (level == grant.size && level == subscription.size) ||
            (level == subscription.size && level + 1 == grant.size && grant[level] == "#")
    }

    private fun filterLevels(filter: String): List<String>? {
        if (filter.isEmpty() || '\u0000' in filter) return null
        val levels = filter.split('/')
        if (levels.withIndex().any { (index, level) ->
                when {
                    level == "#" -> index != levels.lastIndex
                    level == "+" -> false
                    else -> '+' in level || '#' in level
                }
            }) return null
        return levels
    }

    /**
     * 零分配的主题匹配实现。
     *
     * 原实现用 `split("/")` 把 filter 与 topic 各拆成一个 List（外加底层数组与子串），
     * 而本方法位于**发布热路径**：每次 publish 的 ACL 鉴权、每次分发的订阅匹配、
     * 每次跨节点路由都会调用它 —— 分配压力随消息量线性增长，并推高 GC 频率。
     *
     * 这里改为按 '/' 边界逐段比较，全程不创建任何集合/数组/子串。
     * 语义与原先基于 `split` 的递归实现严格一致（包括末尾 '/' 产生空段等边界情况），
     * 由 TopicMatcherTest 中的差分测试保证。
     */
    private fun matchesNoAlloc(filter: String, topic: String): Boolean {
        val fLen = filter.length
        val tLen = topic.length

        var fStart = 0
        var tStart = 0
        // 当前段之后是否还有后续段
        var fHasMore = true
        var tHasMore = true

        while (true) {
            val fSlash = filter.indexOf('/', fStart)
            val tSlash = topic.indexOf('/', tStart)

            // filter 段已用尽 -> topic 段也必须用尽
            if (!fHasMore) return !tHasMore

            // topic 段已用尽 -> 仅当 filter 剩余的最后一段是 "#"
            if (!tHasMore) {
                // 当前 filter 段必须是最后一段（未被 '/' 终止）且内容为 "#"
                return fSlash < 0 && fLen - fStart == 1 && filter[fStart] == '#'
            }

            val fSegLen = if (fSlash < 0) fLen - fStart else fSlash - fStart
            val tSegLen = if (tSlash < 0) tLen - tStart else tSlash - tStart

            // 多层通配符匹配剩余所有层级
            if (fSegLen == 1 && filter[fStart] == '#') return true

            val isPlus = fSegLen == 1 && filter[fStart] == '+'
            if (!isPlus) {
                // 普通段：长度必须一致且逐字符相同
                if (fSegLen != tSegLen) return false
                var i = 0
                while (i < fSegLen) {
                    if (filter[fStart + i] != topic[tStart + i]) return false
                    i++
                }
            }

            // 消费当前段，进入下一段
            fHasMore = fSlash >= 0
            tHasMore = tSlash >= 0
            fStart = if (fHasMore) fSlash + 1 else fLen
            tStart = if (tHasMore) tSlash + 1 else tLen
        }
    }

    /**
     * Validate if a topic filter is valid according to MQTT specification
     */
    fun isValidTopicFilter(filter: String): Boolean {
        if (filter.isEmpty()) return false

        // Check if there are any blank characters included.
        if (filter.any { it.isWhitespace() }) {
            return false
        }

        val parts = filter.split("/")

        for (i in parts.indices) {
            val part = parts[i]

            when {
                part == "#" -> {
                    // # must be the last part
                    return i == parts.size - 1
                }
                part == "+" -> {
                    // + is valid anywhere
                    continue
                }
                part.contains("+") || part.contains("#") -> {
                    // + and # must be standalone
                    return false
                }
            }
        }

        return true
    }

    /**
     * Validate if a topic name is valid (no wildcards allowed)
     */
    fun isValidTopicName(topic: String): Boolean {
        return topic.isNotEmpty()
            && topic.none { it.isWhitespace() }
            && !topic.contains("+")
            && !topic.contains("#")
    }

    /**
     * 从主题过滤器截取前缀,遇到通配符时截断,只要精确前缀
     * @param topicFilter 订阅过滤器
     * @param levelNumber 截取的层级数,默认为2级
     */
    fun extractPrefix(topicFilter: String, levelNumber: Int = 2): String {
        val levels = topicFilter.split("/").filter { it.isNotEmpty() }
        val shardKeyLevels = mutableListOf<String>()

        // 取前shardLevels级，遇到通配符立即截断
        for (level in levels.take(levelNumber)) {
            if (level == "+" || level == "#") break
            shardKeyLevels.add(level)
        }

        return shardKeyLevels.joinToString("/")
    }

    fun isValidClientId(clientId: String, protocolVersion: Int = 5): Pair<Boolean,String>{
        val maxLength = if (protocolVersion == 3) 23 else 127
        return when {
            clientId.length > maxLength ->
                false to "clientId length exceeds limit (maximum $maxLength characters)"
            clientId.any { c -> c == '\u0000' || !(c.isLetterOrDigit() || c == '_' || c == '-') } ->
                false to "clientId contains invalid characters"
            else ->
                true to "clientId is valid"
        }
    }

}
