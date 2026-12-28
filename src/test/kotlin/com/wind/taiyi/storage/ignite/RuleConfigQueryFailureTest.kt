package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.ActionConfigStorage
import com.wind.taiyi.storage.ConnectorConfigStorage
import com.wind.taiyi.storage.RuleStorage
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.action.RetryConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import io.mockk.every
import io.mockk.mockk
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.IgniteException
import org.apache.ignite.cache.query.FieldsQueryCursor
import org.apache.ignite.cache.query.SqlFieldsQuery
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource

class RuleConfigQueryFailureTest {
    @ParameterizedTest // 各公共列表入口均须透传原生查询失败，不能伪装成没有配置。
    @EnumSource(Query::class)
    fun `list queries propagate the original native submission failure`(query: Query) {
        val fixture = fixture(query)
        val failure = IgniteException("configuration query unavailable")
        every { fixture.cache.query(any<SqlFieldsQuery>()) } throws failure

        val thrown = assertThrows(IgniteException::class.java) { fixture.read() }

        assertSame(failure, thrown)
    }

    @ParameterizedTest // 已创建查询的结果物化失败同样须保留异常身份。
    @EnumSource(Query::class)
    fun `list queries propagate the original materialization failure`(query: Query) {
        val fixture = fixture(query)
        val failure = IgniteException("configuration materialization unavailable")
        every { fixture.cursor.all } throws failure

        val thrown = assertThrows(IgniteException::class.java) { fixture.read() }

        assertSame(failure, thrown)
    }

    @ParameterizedTest // 后续行损坏不能返回此前已经转换的部分配置。
    @EnumSource(Query::class)
    fun `list queries expose invalid records instead of returning a partial result`(query: Query) {
        val fixture = fixture(query)
        val invalidRow = validRow(query).toMutableList().apply { this[0] = 99 }
        every { fixture.cursor.all } returns listOf(validRow(query), invalidRow)

        assertThrows(ClassCastException::class.java) { fixture.read() }
    }

    @ParameterizedTest // 正常空结果仍是合法的空配置，并非存储故障。
    @EnumSource(Query::class)
    fun `successful queries without configuration return an empty list`(query: Query) {
        val fixture = fixture(query)

        assertEquals(emptyList<Any>(), fixture.read())
    }

    @ParameterizedTest // 独立有效数据行验证既有字段和字符串枚举转换保持不变。
    @EnumSource(Query::class)
    fun `successful queries materialize complete configuration records`(query: Query) {
        val fixture = fixture(query)
        every { fixture.cursor.all } returns listOf(validRow(query))

        val record = fixture.read().single()

        when (query) {
            Query.RULES, Query.ENABLED_RULES, Query.EVENT_RULES -> assertEquals(
                RuleConfig("rule-1", "Rule one", "SELECT * FROM messages", listOf("action-1"),
                    "sensors/+", EventType.MESSAGE_PUBLISH, RuleConditionType.SQL, true, 7, "description"),
                record
            )
            Query.ACTIONS -> {
                val action = record as ActionConfig
                assertEquals("action-1", action.id)
                assertEquals("Forward one", action.name)
                assertEquals(ActionType.MESSAGE_FORWARD, action.type)
                assertEquals("connector-1", action.connectorId)
                assertEquals(mapOf("topic" to "sensors/#"), action.actionParams)
                assertEquals(RetryConfig(4, 250L, 1.5), action.retry)
                assertEquals(ExecutionMode.PARALLEL, action.executionMode)
                assertEquals(false, action.enabled)
            }
            Query.CONNECTORS -> {
                val connector = record as ConnectorConfig
                assertEquals("connector-1", connector.id)
                assertEquals("HTTP one", connector.name)
                assertEquals(ConnectorType.HTTP, connector.type)
                assertEquals(mapOf("url" to "http://127.0.0.1"), connector.configParams)
            }
        }
    }

    enum class Query(val cacheName: String) {
        RULES("RULES"), ENABLED_RULES("RULES"), EVENT_RULES("RULES"),
        ACTIONS("ACTION_CONFIGS"), CONNECTORS("CONNECTOR_CONFIGS")
    }

    private fun fixture(query: Query): Fixture {
        val ignite = mockk<Ignite>()
        val cache = mockk<IgniteCache<String, Any>>()
        val cursor = mockk<FieldsQueryCursor<List<*>>>()
        every { ignite.getOrCreateCache(any<CacheConfiguration<String, Any>>()) } returns cache
        every { cache.query(any<SqlFieldsQuery>()) } returns cursor
        every { cursor.all } returns emptyList()
        val config = CacheConfig.fromJson(JsonObject().put("name", query.cacheName))
        val read: () -> List<*> = when (query) {
            Query.RULES, Query.ENABLED_RULES, Query.EVENT_RULES -> {
                val storage: RuleStorage = IgniteRuleStorage(ignite, config)
                when (query) {
                    Query.RULES -> storage::getAllRules
                    Query.ENABLED_RULES -> storage::getAllEnabledRules
                    else -> {
                        val byEvent: () -> List<RuleConfig> = {
                            storage.getRulesByEventType(EventType.MESSAGE_PUBLISH)
                        }
                        byEvent
                    }
                }
            }
            Query.ACTIONS -> {
                val storage: ActionConfigStorage = IgniteActionConfigStorage(ignite, config)
                storage::getAllActionConfigs
            }
            Query.CONNECTORS -> {
                val storage: ConnectorConfigStorage = IgniteConnectorConfigStorage(ignite, config)
                storage::getAllConnectorConfigs
            }
        }
        return Fixture(cache, cursor, read)
    }

    private fun validRow(query: Query): List<Any?> = when (query) {
        Query.RULES, Query.ENABLED_RULES, Query.EVENT_RULES -> listOf(
            "rule-1", "Rule one", "SELECT * FROM messages", listOf("action-1"), "sensors/+",
            "MESSAGE_PUBLISH", "SQL", true, 7, "description"
        )
        Query.ACTIONS -> listOf(
            ActionConfig("action-1", "Forward one", ActionType.MESSAGE_FORWARD, "connector-1",
                mapOf("topic" to "sensors/#"), RetryConfig(4, 250L, 1.5), ExecutionMode.PARALLEL, false)
        )
        Query.CONNECTORS -> listOf(
            "connector-1", "HTTP one", "HTTP", mapOf("url" to "http://127.0.0.1")
        )
    }

    private class Fixture(
        val cache: IgniteCache<String, Any>,
        val cursor: FieldsQueryCursor<List<*>>,
        val read: () -> List<*>
    )
}
