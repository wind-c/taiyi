package com.wind.taiyi.verticles.ruleengine.sql

import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.vertx.core.json.JsonObject
import org.apache.calcite.sql.parser.SqlParseException
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * RuleCompiler 单元测试
 */
class SqlRuleCompilerTest {

  private lateinit var compiler: SqlRuleCompiler

  @BeforeEach
  fun setUp() {
    compiler = SqlRuleCompiler()
  }

  @Test
  fun `test basic rule compilation and evaluation`() {
    val rule = RuleConfig(
        ruleId = "test_rule_1",
        name = "测试规则1",
        script = "SELECT clientid, topic, payload_json.temp AS temperature FROM mqtt_events WHERE topic = 'sensor/temp'",
        actionIds = emptyList()
    )

    val parsedRule = compiler.compile(rule)

    assertNotNull(parsedRule, "编译后的规则不应为空")
    assertEquals(rule.ruleId, parsedRule.config.ruleId, "规则ID应该保持一致")
    assertEquals("mqtt_events", parsedRule.tableName, "表名应该正确提取")
    assertTrue(parsedRule.selectFields.isNotEmpty(), "SELECT字段不应为空")

    val (matches, results) = parsedRule.evaluate(JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("temp", 25)
      })
    })
    assertTrue(matches, "WHERE条件应该匹配")
    assertEquals("test_client", results?.get("clientid"))
    assertEquals("sensor/temp", results?.get("topic"))
    assertEquals(25, results?.get("temperature"))
  }

  @Test
  fun `test medium rule compilation and evaluation`() {
    val rule = RuleConfig(
        ruleId = "simple_performance_rule",
        name = "简单表达式性能测试",
        script = """
                SELECT clientid,
                       topic,
                       payload_json.temp AS temperature,
                       payload_json.humidity AS humidity,
                       CURRENT_DATE AS current_day
                FROM mqtt_events
                WHERE topic LIKE 'sensor%' AND payload_json.temp > 30
            """.trimIndent(),
        actionIds = emptyList()
    )

    val parsedRule = compiler.compile(rule)

    assertEquals("mqtt_events", parsedRule?.tableName, "表名应该正确提取")
    assertTrue(parsedRule?.selectFields?.isNotEmpty() == true, "SELECT字段不应为空")

    val (matches, results) = parsedRule.evaluate(JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("temp", 35)
        put("humidity", 60)
      })
    })
    assertTrue(matches, "WHERE条件应该匹配")
    assertEquals("test_client", results?.get("clientid"))
    assertEquals("sensor/temp", results?.get("topic"))
    assertEquals(35, results?.get("temperature"))
  }

  @Test
  fun `test complex expression compilation`() {
    val rule = RuleConfig(
        ruleId = "complex_rule",
        name = "复杂表达式规则",
        script = """
                SELECT clientid,
                       payload_json.temp AS temperature,
                       (payload_json.temp + payload_json.humidity) AS temphum,
                       (payload_json.temp * 2) AS double_temp,
                       payload_json.type AS type,
                       payload_json.num AS num
                FROM mqtt_events
                WHERE topic = 'sensor/temp'
                  AND payload_json.temp > 30
                  AND payload_json.type IN ('temp', 'humidity', 'both')
                  AND payload_json.num NOT IN (1, 2, 3)
                  AND payload_json.humidity BETWEEN 40 AND 80
            """.trimIndent(),
        actionIds = emptyList()
    )

    val parsedRule = compiler.compile(rule)!!

    assertNotNull(parsedRule)
    assertEquals(6, parsedRule.selectFields.size, "应该解析出4个SELECT字段")

    // 验证字段信息
    val tempField = parsedRule.selectFields.find { it.alias == "temperature" }
    assertNotNull(tempField, "应该找到temperature字段")
    assertEquals("payload_json.temp", tempField.expression)
    assertEquals(listOf("payload_json.temp"), tempField.variables)

    val temphumField = parsedRule.selectFields.find { it.alias == "temphum" }
    assertNotNull(temphumField, "应该找到temphum字段")
    assertTrue(temphumField.variables.contains("payload_json.temp"))
    assertTrue(temphumField.variables.contains("payload_json.humidity"))

    val (matches, results) = parsedRule.evaluate(JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("temp", 35)
        put("humidity", 70)
        put("type", "temp")
        put("num", 4)
      })
    })
    assertTrue(matches, "WHERE条件应该匹配")
    assertEquals(70, results?.get("double_temp"))
    assertEquals("temp", results?.get("type"))
    assertEquals(105, results?.get("temphum"))
    assertEquals(35, results?.get("temperature"))
    assertEquals(4, results?.get("num"))
  }

  @Test
  fun `test string functions rule compilation and evaluation`() {
    val rule = RuleConfig(
        ruleId = "string_functions_rule",
        name = "字符串函数测试",
        script = """
            SELECT clientid,
                   LOWER(topic) AS lower_topic,
                   UPPER(payload_json.device_id) AS upper_device_id,
                   CONCAT(topic, '/', payload_json.device_id) AS full_path,
                   LENGTH(payload_json.data) AS data_length,
                   SUBSTRING(payload_json.data, 1, 12) AS data_substring
            FROM mqtt_events
            WHERE topic = 'sensor/temp'
              AND LOWER(payload_json.device_id) = 'temp_sensor_001'
        """.trimIndent(),
        actionIds = emptyList()
    )

    val parsedRule = compiler.compile(rule)!!

    assertEquals("mqtt_events", parsedRule.tableName, "表名应该正确提取")
    assertTrue(parsedRule.selectFields.isNotEmpty(), "SELECT字段不应为空")

    val (matches, results) = parsedRule.evaluate(JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("device_id", "TEMP_SENSOR_001")
        put("data", "This is some sample data")
      })
    })
    assertTrue(matches, "WHERE条件应该匹配")
    assertEquals("test_client", results?.get("clientid"))
    assertEquals("sensor/temp", results?.get("lower_topic"))
    assertEquals("TEMP_SENSOR_001", results?.get("upper_device_id"))
    assertEquals("sensor/temp/TEMP_SENSOR_001", results?.get("full_path"))
    assertEquals(24, results?.get("data_length"))
    assertEquals("This is some", results?.get("data_substring"))
  }

  @Test
  fun `test numeric functions rule compilation and evaluation`() {
    val rule = RuleConfig(
        ruleId = "numeric_functions_rule",
        name = "数值函数测试",
        script = """
            SELECT clientid,
                   topic,
                   ABS(payload_json.temp - 20) AS temp_diff,
                   ROUND(payload_json.humidity * 1.1, 1) AS rounded_humidity,
                   CASE
                       WHEN payload_json.temp > 30 THEN 'HOT'
                       WHEN payload_json.temp < 10 THEN 'COLD'
                       ELSE 'NORMAL'
                   END AS temp_status
            FROM mqtt_events
            WHERE topic = 'sensor/temp'
              AND ABS(payload_json.temp - 25) <= 10
        """.trimIndent(),
        actionIds = emptyList()
    )

    val parsedRule = compiler.compile(rule)!!

    assertEquals("mqtt_events", parsedRule.tableName, "表名应该正确提取")
    assertTrue(parsedRule.selectFields.isNotEmpty(), "SELECT字段不应为空")

    val (matches, results) = parsedRule.evaluate(JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "sensor/temp")
      put("payload_json", JsonObject().apply {
        put("temp", 35)
        put("humidity", 65)
      })
    })
    assertTrue(matches, "WHERE条件应该匹配")
    assertEquals("test_client", results?.get("clientid"))
    assertEquals("sensor/temp", results?.get("topic"))
    assertEquals(71.5, results?.get("rounded_humidity"))
    assertEquals(15, results?.get("temp_diff"))
    assertEquals("HOT", results?.get("temp_status").toString().uppercase())
  }

  @Test
  fun `test invalid script syntax`() {
    val rule = RuleConfig(
        ruleId = "invalid_script_rule",
        name = "无效script规则",
        script = "SELECT FROM WHERE INVALID",  // 无效script
        actionIds = emptyList()
    )

    assertThrows<SqlParseException> {
      compiler.compile(rule)
    }
  }

  @Test
  fun `test rule without WHERE condition`() {
    val rule = RuleConfig(
        ruleId = "no_where_rule",
        name = "无WHERE条件规则",
        script = "SELECT clientid, topic FROM mqtt_events",
        actionIds = emptyList()
    )

    val parsedRule = compiler.compile(rule)

    assertNotNull(parsedRule)
    // 测试评估器在无WHERE条件下的行为
    val context = JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "test/topic")
    }

    val (matches, results) = parsedRule.evaluate(context)
    assertTrue(matches, "无WHERE条件应该总是匹配")
    assertTrue(results!!.isNotEmpty(), "应该返回SELECT结果")
  }

  @Test
  fun `test rules with different event types`() {
    val subscribeRule = RuleConfig(
        ruleId = "subscribe_rule",
        name = "订阅事件规则",
        script = "SELECT clientid, topic_filter FROM mqtt_events WHERE qos > 0",
        actionIds = emptyList()
    )

    val parsedRule = compiler.compile(subscribeRule)

    assertNotNull(parsedRule)
    assertEquals(EventType.MESSAGE_PUBLISH, parsedRule.config.eventType)

    // 验证变量提取包含topic_filter
    val hasTopicFilter = parsedRule.selectFields.any {
      it.variables.contains("topic_filter")
    }
    assertTrue(hasTopicFilter, "应该提取topic_filter变量")
  }

  /**
   * 字符串函数扩展测试用例
   * 覆盖 TRIM、POSITION、REPLACE、LTRIM、RTRIM、LEFT、RIGHT、CONCAT_WS 函数
   */
  @Test
  fun `test extended string functions rule compilation and evaluation`() {
    val rule = RuleConfig(
        ruleId = "extended_string_functions_rule",
        name = "新增字符串函数测试",
        script = """
            SELECT clientid,
                   -- 基础去空格函数
                   TRIM('  Hello World  ') AS trim_str,
                   LTRIM('  Left Trim') AS ltrim_str,
                   RTRIM('Right Trim  ') AS rtrim_str,
                   -- 子串位置查找
                   POSITION('World' IN 'Hello World') AS pos_world,
                   POSITION('Test' IN 'Hello World') AS pos_none,
                   -- 子串替换
                   REPLACE('Hello World', 'World', 'Calcite') AS replace_str,
                   REPLACE('Repeat Repeat', 'Repeat') AS replace_empty,
                   -- 字符串截取
                   LEFT('Hello Calcite', 5) AS left_str,
                   RIGHT('Hello Calcite', 7) AS right_str,
                   -- 分隔符拼接
                   CONCAT_WS('-', 'sensor', 'temp', '001') AS concat_ws_str,
                   CONCAT_WS('|', 'a', null, 'c') AS concat_ws_null,
                   -- 组合使用
                   TRIM(LEADING '#' FROM '###Test###') AS trim_leading,
                   TRIM(TRAILING '#' FROM '###Test###') AS trim_trailing
            FROM mqtt_events
            WHERE topic = 'sensor/humidity'
              AND POSITION('humidity' IN topic) > 0
        """.trimIndent(),
        actionIds = emptyList()
    )

    // 编译规则
    val parsedRule = compiler.compile(rule)!!

    // 验证编译结果
    assertEquals("mqtt_events", parsedRule.tableName, "表名应该正确提取")
    assertTrue(parsedRule.selectFields.isNotEmpty(), "SELECT字段不应为空")
    // 验证包含所有测试的函数字段
    val expectedFieldAlias = listOf("trim_str", "ltrim_str", "rtrim_str", "pos_world", "pos_none",
      "replace_str", "replace_empty", "left_str", "right_str", "concat_ws_str",
      "concat_ws_null", "trim_leading", "trim_trailing"
    )
    assertTrue(getAlias(parsedRule.selectFields).containsAll(expectedFieldAlias), "应包含所有测试字段")

    // 构造测试数据
    val testData = JsonObject().apply {
      put("clientid", "test_client_002")
      put("topic", "sensor/humidity")
      put("payload_json", JsonObject().apply {
        put("device_id", "HUMI_SENSOR_001")
        put("data", "  Test Data With Spaces  ")
      })
    }

    // 执行评估
    val (matches, results) = parsedRule.evaluate(testData)

    // 验证 WHERE 条件匹配
    assertTrue(matches, "WHERE条件应该匹配（topic包含humidity）")

    // 逐个验证函数执行结果
    assertEquals("test_client_002", results?.get("clientid"), "clientid 应匹配")

    // POSITION 函数
    assertEquals(7, results?.get("pos_world"), "POSITION 应找到World在第7位（1索引）")
    assertEquals(0, results?.get("pos_none"), "POSITION 未找到子串应返回0")

    // REPLACE 函数
    assertEquals("Hello Calcite", results?.get("replace_str"), "REPLACE 应替换子串")
    assertEquals(" ", results?.get("replace_empty"), "REPLACE 缺省新子串应为空字符串")

    // LEFT/RIGHT 函数
    assertEquals("Hello", results?.get("left_str"), "LEFT 应截取前5个字符")
    assertEquals("Calcite", results?.get("right_str"), "RIGHT 应截取后7个字符")

    // TRIM 函数
    assertEquals("Hello World", results?.get("trim_str"), "TRIM 应去除两端空格")
    assertEquals("Left Trim", results?.get("ltrim_str"), "LTRIM 应去除左侧空格")
    assertEquals("Right Trim", results?.get("rtrim_str"), "RTRIM 应去除右侧空格")
    assertEquals("Test###", results?.get("trim_leading"), "TRIM LEADING 应去除左侧#")
    assertEquals("###Test", results?.get("trim_trailing"), "TRIM TRAILING 应去除右侧#")

    // CONCAT_WS 函数
    assertEquals("sensor-temp-001", results?.get("concat_ws_str"), "CONCAT_WS 应用-拼接字符串")
    assertEquals("a|c", results?.get("concat_ws_null"), "CONCAT_WS 应忽略null值")
  }

  /**
   * 测试函数边界场景（空字符串、null值、超长字符串）
   */
  @Test
  fun `test string functions edge cases`() {
    val rule = RuleConfig(
        ruleId = "string_functions_edge_case",
        name = "字符串函数边界测试",
        script = """
            SELECT
                   TRIM('') AS trim_empty,
                   LTRIM('') AS ltrim_empty,
                   RTRIM('') AS rtrim_empty,
                   LENGTH('') AS length_empty,
                   POSITION('' IN 'Any String') AS pos_empty,
                   REPLACE('abc', 'a', 'b') AS replace_abc,
                   CONCAT_WS(',', '', 'test') AS concat_ws_empty,
                   LEFT('Short', 10) AS left_long,
                   RIGHT('Short', 10) AS right_long
            FROM mqtt_events
            WHERE topic = 'sensor/edge'
        """.trimIndent(),
        actionIds = emptyList()
    )

    val parsedRule = compiler.compile(rule)!!

    val testData = JsonObject().apply {
      put("clientid", "edge_client")
      put("topic", "sensor/edge")
    }

    val (matches, results) = parsedRule.evaluate(testData)

    assertTrue(matches, "WHERE条件应匹配")
    assertEquals("", results?.get("trim_empty"), "TRIM空字符串应返回空")
    assertEquals("", results?.get("ltrim_empty"), "LTRIM空字符串应返回空")
    assertEquals("", results?.get("rtrim_empty"), "RTRIM空字符串应返回空")
    assertEquals(0, results?.get("length_empty"), "空字符串长度应为0")
    assertEquals(1, results?.get("pos_empty"), "空字符串匹配应返回1（script标准）")
    assertEquals("bbc", results?.get("replace_abc"))
    assertEquals(",test", results?.get("concat_ws_empty"), "CONCAT_WS 应处理空字符串")
    assertEquals("Short", results?.get("left_long"), "LEFT超过长度应返回原字符串")
    assertEquals("Short", results?.get("right_long"), "RIGHT超过长度应返回原字符串")
  }

  /**
   * 测试数值计算函数（MOD、FLOOR、SQRT、SIGN、POWER）编译及评估
   * 覆盖正常场景和边界场景（零值、负数、极值）
   */
  @Test
  fun `test numeric calculation functions rule compilation and evaluation`() {
    val rule = RuleConfig(
        ruleId = "numeric_calc_functions_rule",
        name = "数值计算函数测试",
        script = """
            SELECT clientid,
                   -- 取模函数
                   MOD(payload_json.num1, payload_json.num2) AS mod_normal,
                   MOD(7, 0) AS mod_zero,
                   MOD(-9, 4) AS mod_negative,
                   -- 向下取整
                   FLOOR(3.8) AS floor_positive,
                   FLOOR(-3.2) AS floor_negative,
                   FLOOR(5) AS floor_integer,
                   -- 平方根
                   SQRT(16) AS sqrt_positive,
                   SQRT(0) AS sqrt_zero,
                   SQRT(-25) AS sqrt_negative,
                   -- 符号函数
                   SIGN(20) AS sign_positive,
                   SIGN(-15) AS sign_negative,
                   SIGN(0) AS sign_zero,
                   -- 幂函数
                   POWER(2, 3) AS power_normal,
                   POWER(5, 0) AS power_zero,
                   POWER(3, -2) AS power_negative_exp
            FROM mqtt_events
            WHERE topic = 'sensor/numeric'
              AND SIGN(payload_json.temp - 25) = 1 -- 温度大于25
        """.trimIndent(),
        actionIds = emptyList(),
        enabled = true,
        priority = 1
    )

    // 编译规则
    val parsedRule = compiler.compile(rule)!!

    // 验证编译结果
    assertEquals("mqtt_events", parsedRule.tableName, "表名应该正确提取")
    val expectedAliases = listOf(
      "mod_normal", "mod_zero", "mod_negative",
      "floor_positive", "floor_negative", "floor_integer",
      "sqrt_positive", "sqrt_zero", "sqrt_negative",
      "sign_positive", "sign_negative", "sign_zero",
      "power_normal", "power_zero", "power_negative_exp"
    )
    assertTrue(getAlias(parsedRule.selectFields).containsAll(expectedAliases), "应包含所有数值函数测试字段")

    // 构造测试数据
    val testData = JsonObject().apply {
      put("clientid", "numeric_client_001")
      put("topic", "sensor/numeric")
      put("payload_json", JsonObject().apply {
        put("num1", 15)
        put("num2", 4)
        put("temp", 30) // 大于25，满足WHERE条件
      })
    }

    // 执行评估
    val (matches, results) = parsedRule.evaluate(testData)

    // 验证WHERE条件匹配
    assertTrue(matches, "WHERE条件应该匹配（温度大于25）")

    // 验证数值函数结果
    assertEquals("numeric_client_001", results?.get("clientid"), "clientid应匹配")

    // MOD函数
    assertEquals(3, results?.get("mod_normal").toString().toInt(), "MOD(15,4)应返回3")
    assertNull(results?.get("mod_zero"), "MOD(7,0)应返回null")
    assertEquals(-1, results?.get("mod_negative"), "MOD(-9,4)应返回-1")

    // FLOOR函数
    assertEquals(3, results?.get("floor_positive"), "FLOOR(3.8)应返回3")
    assertEquals(-4, results?.get("floor_negative"), "FLOOR(-3.2)应返回-4")
    assertEquals(5, results?.get("floor_integer"), "FLOOR(5)应返回5")

    // SQRT函数
    assertEquals(4, results?.get("sqrt_positive"), "SQRT(16)应返回4")
    assertEquals(0, results?.get("sqrt_zero"), "SQRT(0)应返回0")
    assertNull(results?.get("sqrt_negative"), "SQRT(-25)应返回null")

    // SIGN函数
    assertEquals(1, results?.get("sign_positive"), "SIGN(20)应返回1")
    assertEquals(-1, results?.get("sign_negative"), "SIGN(-15)应返回-1")
    assertEquals(0, results?.get("sign_zero"), "SIGN(0)应返回0")

    // POWER函数
    assertEquals(8, results?.get("power_normal"), "POWER(2,3)应返回8")
    assertEquals(1, results?.get("power_zero"), "POWER(5,0)应返回1")
    assertEquals(0.1111111111111111, results?.get("power_negative_exp"), "POWER(3,-2)应返回1/9")
  }

  /**
   * 测试数值函数 TRUNC/CEIL（含别名 TRUNCATE/CEILING）的边界场景和常规场景
   * 覆盖：正数/负数/零、指定小数位/默认整数、空值、超大数值、超小数值等场景
   */
  @Test
  fun `test numeric functions TRUNC and CEIL edge cases`() {
    // 1. 构造测试规则：包含 TRUNC/CEIL 及其别名、不同参数组合
    val rule = RuleConfig(
        ruleId = "numeric_functions_trunc_ceil_edge_case",
        name = "数值函数TRUNC和CEIL边界测试",
        script = """
            SELECT
                   -- CEIL/CEILING 测试：正数、负数、零、整数、小数
                   CEIL(3.14) AS ceil_positive_decimal,
                   CEIL(-3.14) AS ceil_negative_decimal,
                   CEIL(5) AS ceil_integer,
                   CEIL(0) AS ceil_zero,
                   CEILING(2.718) AS ceiling_alias,
                   --CEIL(null) AS ceil_null,
                   -- TRUNC/TRUNCATE 测试：默认小数位、指定正小数位、指定负小数位、负数、零、空值
                   TRUNCATE(3.1415926) AS trunc_default,
                   TRUNCATE(3.1415926, 2) AS trunc_positive_scale,
                   TRUNCATE(3.1415926, -1) AS trunc_negative_scale,
                   TRUNCATE(-3.1415926, 1) AS trunc_negative_num,
                   TRUNCATE(0) AS trunc_zero,
                   TRUNCATE(1234.5678, 3) AS truncate_alias,
                   --TRUNCATE(null) AS trunc_null,
                   -- 极端场景：超大数值、超小数值
                   CEIL(9999999999.999) AS ceil_large_num,
                   TRUNCATE(0.010000123, 6) AS trunc_small_num
            FROM mqtt_events
            WHERE topic = 'sensor/numeric'
        """.trimIndent(),
        actionIds = emptyList(),
        enabled = true,
        priority = 1
    )

    // 2. 编译规则
    val parsedRule = compiler.compile(rule)!!

    // 3. 构造测试数据（包含匹配的 topic）
    val testData = JsonObject().apply {
      put("clientid", "numeric_client")
      put("topic", "sensor/numeric")
      // 可添加数值字段用于函数计算，此处函数参数为常量，无需额外数据
    }

    // 4. 执行规则评估
    val (matches, results) = parsedRule.evaluate(testData)

    // 5. 断言：WHERE 条件应匹配
    assertTrue(matches, "WHERE条件（topic = 'sensor/numeric'）应匹配")

    // 6. 断言：CEIL/CEILING 函数结果
    assertEquals(4, results?.get("ceil_positive_decimal"), "CEIL(3.14) 应向上取整为4")
    assertEquals(-3, results?.get("ceil_negative_decimal"), "CEIL(-3.14) 应向上取整为-3")
    assertEquals(5, results?.get("ceil_integer"), "CEIL(5) 应返回5")
    assertEquals(0, results?.get("ceil_zero"), "CEIL(0) 应返回0")
    assertEquals(3, results?.get("ceiling_alias"), "CEILING(2.718) 应向上取整为3")
    //assertNull(results?.get("ceil_null"), "CEIL(null) 应返回null")
    assertEquals(1.0E10, results?.get("ceil_large_num"), "CEIL(9999999999.999) 应向上取整为10000000000")

    // 7. 断言：TRUNC/TRUNCATE 函数结果
    assertEquals(3, results?.get("trunc_default"), "TRUNC(3.1415926) 默认截断应返回3")
    assertEquals(3.14, results?.get("trunc_positive_scale"), "TRUNC(3.1415926, 2) 应截断为3.14")
    assertEquals(0, results?.get("trunc_negative_scale"), "TRUNC(3.1415926, -1) 应截断为0")
    assertEquals(-3.1, results?.get("trunc_negative_num"), "TRUNC(-3.1415926, 1) 应截断为-3.1")
    assertEquals(0, results?.get("trunc_zero"), "TRUNC(0) 应返回0")
    assertEquals(1234.567, results?.get("truncate_alias"), "TRUNCATE(1234.5678, 3) 应截断为1234.567")
    //assertNull(results?.get("trunc_null"), "TRUNC(null) 应返回null")
    assertEquals(0.01, results?.get("trunc_small_num"), "TRUNC(0.010000123, 6) 应截断为0.01")
  }

  /**
   * 测试日期时间函数 FROM_UNIXTIME、UNIX_TIMESTAMP、DATE_FORMAT、CURRENT_TIMESTAMP、CURRENT_DATE、CURRENT_TIME
   */
  @Test
  fun `test datetime functions`() {
    val rule = RuleConfig(
        ruleId = "datetime_rule",
        name = "日期时间函数测试",
        script = """
            SELECT
                FROM_UNIXTIME(1765960682) AS datetime_str,
                UNIX_TIMESTAMP('2021-01-01') AS timestamp_val,
                DATE_FORMAT(CURRENT_TIMESTAMP(3)) AS formatted_date,
                CURRENT_DATE() AS today,
                CURRENT_TIME(0) AS now_time
            FROM mqtt_events
            WHERE topic = 'test'
        """.trimIndent(),
        actionIds = emptyList(),
        enabled = true,
        priority = 1
    )

    val parsedRule = compiler.compile(rule)!!
    assertNotNull(parsedRule)

    val testData = JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "test")
    }
    val (matches, results) = parsedRule.evaluate(testData)

    assertTrue(matches)
    assertNotNull(results)
    assertEquals("2025-12-17 16:38:02", results?.get("datetime_str"))
    assertEquals(1609459200L, results?.get("timestamp_val"))
    assertNotNull(results?.get("formatted_date"))
    assertNotNull(results?.get("today"))
    assertNotNull(results?.get("now_time"))
  }

  /**
   * EXTRACT 函数测试用例（覆盖 DATE/TIMESTAMP 类型的核心提取单位）
   */
  @Test
  fun `test extract function`() {
    val rule = RuleConfig(
        ruleId = "extract_function_test",
        name = "EXTRACT 函数测试",
        script = """
            SELECT
                -- 从 DATE 类型提取：年、月、日、季度
                EXTRACT(YEAR FROM TO_DATE('2024-12-17', 'YYYY-MM-DD')) AS extract_year,
                EXTRACT(MONTH FROM TO_DATE('2024-12-17', 'YYYY-MM-DD')) AS extract_month,
                EXTRACT(DAY FROM TO_DATE('2024-12-17', 'YYYY-MM-DD')) AS extract_day,
                EXTRACT(QUARTER FROM TO_DATE('2024-12-17', 'YYYY-MM-DD')) AS extract_quarter,
                -- 从 TIMESTAMP 类型提取：小时、分钟、秒
                EXTRACT(HOUR FROM TO_TIMESTAMP('2024-12-17 16:38:02', 'YYYY-MM-DD HH24:MI:SS')) AS extract_hour,
                EXTRACT(MINUTE FROM TO_TIMESTAMP('2024-12-17 16:38:02', 'YYYY-MM-DD HH24:MI:SS')) AS extract_minute,
                EXTRACT(SECOND FROM TO_TIMESTAMP('2024-12-17 16:38:02', 'YYYY-MM-DD HH24:MI:SS')) AS extract_second,
                -- 从 CURRENT_TIMESTAMP 提取周数（扩展测试）
                EXTRACT(WEEK FROM CURRENT_TIMESTAMP()) AS extract_week
            FROM mqtt_events
            WHERE topic = 'test'
        """.trimIndent(),
        actionIds = emptyList(),
        enabled = true,
        priority = 1
    )

    // 2. 编译规则
    val parsedRule = compiler.compile(rule)!!
    assertNotNull(parsedRule, "EXTRACT 函数规则编译失败")

    // 3. 构造测试数据（仅需满足 WHERE 条件）
    val testData = JsonObject().apply {
      put("topic", "test")
    }

    // 4. 执行规则求值
    val (matches, results) = parsedRule.evaluate(testData)

    // 5. 基础断言：验证匹配结果和结果集非空
    assertTrue(matches, "WHERE 条件匹配失败")
    assertNotNull(results, "EXTRACT 函数结果集为空")

    // ---------------------- EXTRACT 函数精准断言 ----------------------
    // 1. 从 DATE 类型提取的结果断言
    val extractYear = results?.get("extract_year") as Number
    assertEquals(2024, extractYear.toInt(), "提取年份错误：预期 2024")

    val extractMonth = results?.get("extract_month") as Number
    assertEquals(12, extractMonth.toInt(), "提取月份错误：预期 12")

    val extractDay = results?.get("extract_day") as Number
    assertEquals(17, extractDay.toInt(), "提取日期错误：预期 17")

    val extractQuarter = results?.get("extract_quarter") as Number
    assertEquals(4, extractQuarter.toInt(), "提取季度错误：12月属于第四季度，预期 4")

    // 2. 从 TIMESTAMP 类型提取的结果断言
    val extractHour = results?.get("extract_hour") as Number
    assertEquals(16, extractHour.toInt(), "提取小时错误：预期 16")

    val extractMinute = results?.get("extract_minute") as Number
    assertEquals(38, extractMinute.toInt(), "提取分钟错误：预期 38")

    val extractSecond = results?.get("extract_second") as Number
    assertEquals(2, extractSecond.toInt(), "提取秒数错误：预期 2")

    // 3. 周数断言（只需验证为有效数值，因周数随时间变化）
    val extractWeek = results?.get("extract_week") as Number
    assertTrue(extractWeek.toInt() in 1..53, "提取周数错误：应在 1-53 范围内")
  }

  /**
   * 测试日期转换和计算函数 TO_DATE、TO_TIMESTAMP、DATE_ADD、DATE_DIFF
   */
  @Test
  fun `test date arithmetic functions`() {
    val rule = RuleConfig(
        ruleId = "date_conversion_rule",
        name = "日期转换和计算函数测试",
        script = """
            SELECT
                TO_DATE('2024-12-17', 'YYYY-MM-DD') AS date_val,
                TO_TIMESTAMP('2024-12-17 16:38:02', 'YYYY-MM-DD HH24:MI:SS') AS ts_val
            FROM mqtt_events
            WHERE topic = 'test'
        """.trimIndent(),
        actionIds = emptyList(),
        enabled = true,
        priority = 1
    )

    val parsedRule = compiler.compile(rule)!!
    assertNotNull(parsedRule)

    val testData = JsonObject().apply {
      put("clientid", "test_client")
      put("topic", "test")
    }
    val (matches, results) = parsedRule.evaluate(testData)

    assertTrue(matches)
    assertNotNull(results)

    // Test TO_DATE function
    assertEquals("2024-12-17", results?.get("date_val"))

    // Test TO_TIMESTAMP function
    assertNotNull(results?.get("ts_val"))
  }

}
