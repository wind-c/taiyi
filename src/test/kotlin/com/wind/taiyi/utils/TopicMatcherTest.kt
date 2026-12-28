package com.wind.taiyi.utils

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Assertions.*

class TopicMatcherTest {

    @Test
    // 前导分隔符保留空层级，根通配符仍须独占当前层级。
    fun rootFiltersAndTopicNamesPreserveLeadingLevels() {
        listOf("#", "+", "+/metrics", "/#", "/+", "/", "\$SYS/#").forEach { filter ->
            assertTrue(TopicMatcher.isValidTopicFilter(filter), filter)
        }
        listOf("/", "/metrics", "//metrics", "\$SYS/status").forEach { topic ->
            assertTrue(TopicMatcher.isValidTopicName(topic), topic)
        }
        assertFalse(TopicMatcher.isValidTopicFilter("#/metrics"))
        assertFalse(TopicMatcher.isValidTopicFilter("+metrics"))
    }

    @Test
    // 根通配符跳过系统主题，但斜线后的美元符号属于普通层级。
    fun rootWildcardsExcludeOnlyTopicsBeginningWithDollar() {
        assertFalse(TopicMatcher.matches("#", "\$SYS/status"))
        assertFalse(TopicMatcher.matches("+/status", "\$SYS/status"))
        assertFalse(TopicMatcher.matches("+", "\$SYS"))
        assertTrue(TopicMatcher.matches("\$SYS/#", "\$SYS"))
        assertTrue(TopicMatcher.matches("\$SYS/+", "\$SYS/status"))
        assertTrue(TopicMatcher.matches("+/status", "/status"))
        assertTrue(TopicMatcher.matches("/#", "/\$SYS/status"))
    }

    @Test
    fun `test exact topic match`() {
        assertTrue(TopicMatcher.matches("sensor/temperature", "sensor/temperature"))
        assertFalse(TopicMatcher.matches("sensor/temperature", "sensor/humidity"))
    }

    @Test
    fun `test single level wildcard`() {
        assertTrue(TopicMatcher.matches("sensor/+", "sensor/temperature"))
        assertTrue(TopicMatcher.matches("sensor/+", "sensor/humidity"))
        assertFalse(TopicMatcher.matches("sensor/+", "sensor/room/temperature"))
    }

    @Test
    fun `test multi level wildcard`() {
        assertTrue(TopicMatcher.matches("sensor/#", "sensor/temperature"))
        assertTrue(TopicMatcher.matches("sensor/#", "sensor/room/temperature"))
        assertTrue(TopicMatcher.matches("sensor/#", "sensor/room/1/temperature"))
        assertFalse(TopicMatcher.matches("sensor/#", "device/temperature"))
    }

    @Test
    fun `test complex wildcard patterns`() {
        assertTrue(TopicMatcher.matches("sensor/+/temperature", "sensor/room1/temperature"))
        assertTrue(TopicMatcher.matches("sensor/+/temperature", "sensor/room2/temperature"))
        assertFalse(TopicMatcher.matches("sensor/+/temperature", "sensor/room1/humidity"))

        assertTrue(TopicMatcher.matches("+/+/temperature", "sensor/room1/temperature"))
        assertTrue(TopicMatcher.matches("+/+/temperature", "device/room1/temperature"))
    }

    @Test
    fun `test topic filter validation`() {
        assertTrue(TopicMatcher.isValidTopicFilter("sensor/temperature"))
        assertTrue(TopicMatcher.isValidTopicFilter("sensor/+"))
        assertTrue(TopicMatcher.isValidTopicFilter("sensor/#"))
        assertTrue(TopicMatcher.isValidTopicFilter("sensor/+/temperature"))

        assertFalse(TopicMatcher.isValidTopicFilter("sensor/temp+"))
        assertFalse(TopicMatcher.isValidTopicFilter("sensor/#/temperature"))
        assertFalse(TopicMatcher.isValidTopicFilter(""))
    }

    @Test
    fun `test topic name validation`() {
        assertTrue(TopicMatcher.isValidTopicName("sensor/temperature"))
        assertTrue(TopicMatcher.isValidTopicName("device/room1/temperature"))

        assertFalse(TopicMatcher.isValidTopicName("sensor/+"))
        assertFalse(TopicMatcher.isValidTopicName("sensor/#"))
        assertFalse(TopicMatcher.isValidTopicName(""))
    }

    /**
     * Regression test for wildcard cross-node delivery bug:
     * TopicMatcher.matches() parameter order must be (filter, topic) — filter first, topic second.
     * Passing (topic, filter) causes wildcard matches to always fail.
     */
    @Test
    fun `test wildcard matching parameter order regression`() {
        // Correct order: filter (may contain wildcards) as first param, topic as second
        // These MUST return true — this is the correct usage
        assertTrue(TopicMatcher.matches("testtopic/#", "testtopic/wctest_hello"),
            "Wildcard # must match multi-level topic")
        assertTrue(TopicMatcher.matches("testtopic/+/info", "testtopic/abc/info"),
            "Wildcard + must match single-level topic")
        assertTrue(TopicMatcher.matches("#", "any/deep/nested/topic"),
            "Root wildcard # must match any topic")
        assertTrue(TopicMatcher.matches("+/+", "sensor/temperature"),
            "Multiple + wildcards must match respective levels")

        // Reversed order: topic as first param, filter as second — MUST return false
        // This is the bug pattern that was in ClientManager.distributeRemoteMessageToLocalClients
        assertFalse(TopicMatcher.matches("testtopic/wctest_hello", "testtopic/#"),
            "Reversed params: actual topic as filter, wildcard pattern as topic must NOT match")
        assertFalse(TopicMatcher.matches("testtopic/abc/info", "testtopic/+/info"),
            "Reversed params: actual topic as filter, wildcard pattern as topic must NOT match")
        assertFalse(TopicMatcher.matches("any/deep/nested/topic", "#"),
            "Reversed params: deep topic as filter, wildcard as topic must NOT match")

        // Exact topics should work symmetrically (both orders true)
        assertTrue(TopicMatcher.matches("testtopic/t2", "testtopic/t2"),
            "Exact topic match must be symmetric")
    }

    /**
     * 差分测试：零分配实现必须与原基于 split 的实现语义完全一致。
     * 覆盖空串、末尾 '/'（产生空段）、连续 '/'、通配符等边界组合。
     */
    @Test
    fun `test zero alloc matcher is semantically identical to split based reference`() {
        val segments = listOf("a", "b", "c", "+", "#", "")
        val candidates = mutableListOf<String>()
        for (s1 in segments) {
            candidates.add(s1)
            for (s2 in segments) {
                candidates.add("$s1/$s2")
                for (s3 in segments) {
                    candidates.add("$s1/$s2/$s3")
                }
            }
        }
        val corpus = candidates.distinct()
        for (filter in corpus) {
            for (topic in corpus) {
                assertEquals(
                    referenceMatches(filter, topic),
                    TopicMatcher.matches(filter, topic),
                    "semantics diverged for filter='$filter' topic='$topic'"
                )
            }
        }
    }

    /**
     * 边界场景：末尾 '/' 产生的空段语义（split 与零分配实现必须一致）。
     */
    @Test
    fun `test trailing slash edge cases`() {
        // "a/" 是两段（"a" 与空串），因此不匹配只有一段的 "a"
        assertFalse(TopicMatcher.matches("a/", "a"))
        assertTrue(TopicMatcher.matches("a/", "a/"))
        assertTrue(TopicMatcher.matches("a/+", "a/"))
        // "#" 结尾的过滤器可匹配其前缀 topic
        assertTrue(TopicMatcher.matches("a/#", "a"))
        assertTrue(TopicMatcher.matches("a/#", "a/b"))
        // 非法过滤器（'#' 不在末尾）不会因为零分配实现而改变行为
        assertFalse(TopicMatcher.matches("a/#/b", "a"))
        assertTrue(TopicMatcher.matches("a/#/b", "a/x"))
    }

    /** 原基于 split 的参考实现，仅用于差分测试对照 */
    private fun referenceMatches(filter: String, topic: String): Boolean {
        if (filter == topic) return true
        if (filter == "#") return true

        val filterParts = filter.split("/")
        val topicParts = topic.split("/")

        return referenceMatchParts(filterParts, topicParts, 0, 0)
    }

    private fun referenceMatchParts(
        filterParts: List<String>,
        topicParts: List<String>,
        filterIndex: Int,
        topicIndex: Int
    ): Boolean {
        if (filterIndex >= filterParts.size) {
            return topicIndex >= topicParts.size
        }

        if (topicIndex >= topicParts.size) {
            return filterIndex == filterParts.size - 1 && filterParts[filterIndex] == "#"
        }

        val filterPart = filterParts[filterIndex]
        val topicPart = topicParts[topicIndex]

        return when (filterPart) {
            "#" -> true
            "+" -> referenceMatchParts(filterParts, topicParts, filterIndex + 1, topicIndex + 1)
            else -> {
                if (filterPart == topicPart) {
                    referenceMatchParts(filterParts, topicParts, filterIndex + 1, topicIndex + 1)
                } else {
                    false
                }
            }
        }
    }
}
