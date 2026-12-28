package com.wind.taiyi.e2e.scenarios

import com.wind.taiyi.e2e.E2eTestConfig
import com.wind.taiyi.e2e.RuleEngineE2eTestBase
import com.wind.taiyi.e2e.RuleEngineSetupHelper
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * E2E场景：EventBus CRUD全生命周期
 *
 * 验证Connector/Action/Rule的创建、查询、更新、删除全流程
 */
@Tag("e2e")
class RuleCrudE2eTest : RuleEngineE2eTestBase() {

    private val connectorId = "e2e-crud-connector"
    private val actionId = "e2e-crud-action"
    private val ruleId = "e2e-crud-rule"

    @BeforeEach
    fun setup() {
        runBlocking {
        // 仅确保环境就绪，具体CRUD由测试方法自行执行
        }
    }

    @AfterEach
    fun cleanup() {
        runBlocking {
            val eventBus = getVertx().eventBus()
            RuleEngineSetupHelper.cleanupPipeline(eventBus, ruleId, actionId, connectorId)
        }
    }

    @Test
    fun `create connector should succeed`(): Unit = runBlocking {
        val eventBus = getVertx().eventBus()

        val result = RuleEngineSetupHelper.createKafkaProducerConnector(
            eventBus, connectorId,
            E2eTestConfig.kafkaBrokers, "e2e_crud_test", "crudKafkaProps"
        )

        assertTrue(result.getBoolean("success"), "Connector creation should succeed")
    }

    @Test
    fun `full crud lifecycle should work`(): Unit = runBlocking {
        val eventBus = getVertx().eventBus()

        // Step 1: 创建Connector
        val connectorResult = RuleEngineSetupHelper.createKafkaProducerConnector(
            eventBus, connectorId,
            E2eTestConfig.kafkaBrokers, "e2e_crud_test", "crudKafkaProps"
        )
        assertTrue(connectorResult.getBoolean("success"), "Connector creation should succeed")

        // Step 2: 创建Action
        val actionResult = RuleEngineSetupHelper.createForwardAction(
            eventBus, actionId, "CRUD Test Action", connectorId
        )
        assertTrue(actionResult.getBoolean("success"), "Action creation should succeed")

        // Step 3: 创建Rule
        val ruleResult = RuleEngineSetupHelper.createSqlRule(
            eventBus, ruleId, "CRUD Test Rule",
            "SELECT * FROM \"crud/test\"", listOf(actionId), "crud/test"
        )
        assertTrue(ruleResult.getBoolean("success"), "Rule creation should succeed")

        // Step 4: 查询Rule
        val getResult = RuleEngineSetupHelper.getRule(eventBus, ruleId)
        assertEquals(ruleId, getResult.getString("ruleId"), "Get rule should return correct ruleId")
        assertEquals("CRUD Test Rule", getResult.getString("name"), "Get rule should return correct name")

        // Step 5: 列出Rules
        val listResult = RuleEngineSetupHelper.listRules(eventBus)
        val rules = listResult.getJsonArray("rules")
        assertTrue(rules.size() > 0, "Rule list should not be empty")

        val foundRule = rules.list.any { (it is JsonObject) && it.getString("ruleId") == ruleId }
        assertTrue(foundRule, "Rule list should contain the created rule")

        // Step 6: 列出Actions
        val actionListResult = RuleEngineSetupHelper.listActions(eventBus)
        val actions = actionListResult.getJsonArray("actions")
        val foundAction = actions.list.any { (it is JsonObject) && it.getString("id") == actionId }
        assertTrue(foundAction, "Action list should contain the created action")

        // Step 7: 删除Rule
        val deleteResult = RuleEngineSetupHelper.deleteRule(eventBus, ruleId)
        assertTrue(deleteResult.getBoolean("success"), "Rule deletion should succeed")

        // Step 8: 验证Rule已删除（getRule应返回失败）
        try {
            RuleEngineSetupHelper.getRule(eventBus, ruleId)
            fail("Getting deleted rule should fail with 404")
        } catch (e: Exception) {
            assertTrue(
                e.message?.contains("404") == true || e.message?.contains("not found") == true,
                "Should get 404 or not found error. Got: ${e.message}"
            )
        }

        // Step 9: 删除Action和Connector
        val deleteActionResult = RuleEngineSetupHelper.deleteAction(eventBus, actionId)
        assertTrue(deleteActionResult.getBoolean("success"), "Action deletion should succeed")

        val deleteConnectorResult = RuleEngineSetupHelper.deleteConnector(eventBus, connectorId)
        assertTrue(deleteConnectorResult.getBoolean("success"), "Connector deletion should succeed")
    }

    @Test
    fun `update rule should recompile`(): Unit = runBlocking {
        val eventBus = getVertx().eventBus()

        // 创建链路
        RuleEngineSetupHelper.createKafkaProducerConnector(
            eventBus, connectorId,
            E2eTestConfig.kafkaBrokers, "e2e_crud_update_test", "crudUpdateKafkaProps"
        )
        RuleEngineSetupHelper.createForwardAction(
            eventBus, actionId, "CRUD Update Action", connectorId
        )
        RuleEngineSetupHelper.createSqlRule(
            eventBus, ruleId, "CRUD Update Rule",
            "SELECT * FROM \"crud/update\"", listOf(actionId), "crud/update"
        )

        delay(300)

        // 更新规则
        val updatedRule = JsonObject().apply {
            put("ruleId", ruleId)
            put("name", "Updated CRUD Rule")
            put("script", "SELECT clientid, topic FROM \"crud/update\"")
            put("actionIds", io.vertx.core.json.JsonArray(listOf(actionId)))
            put("topicFilter", "crud/update")
            put("eventType", "MESSAGE_PUBLISH")
            put("conditionType", "SQL")
            put("enabled", true)
            put("priority", 10)
        }

        val updateResult = RuleEngineSetupHelper.updateRule(eventBus, ruleId, updatedRule)
        assertTrue(updateResult.getBoolean("success"), "Rule update should succeed")

        // 验证更新后的规则
        val getResult = RuleEngineSetupHelper.getRule(eventBus, ruleId)
        assertEquals("Updated CRUD Rule", getResult.getString("name"), "Rule name should be updated")
        assertEquals(10, getResult.getInteger("priority"), "Rule priority should be updated")
    }
}
