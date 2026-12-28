package com.wind.taiyi.verticles.ruleengine.script

import com.googlecode.aviator.AviatorEvaluator
import com.googlecode.aviator.AviatorEvaluatorInstance
import com.googlecode.aviator.Feature
import com.googlecode.aviator.Options
import com.wind.taiyi.verticles.ruleengine.rule.Rule
import com.wind.taiyi.verticles.ruleengine.rule.RuleCompiler
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import org.slf4j.LoggerFactory

class ScriptRuleCompiler : RuleCompiler<ScriptRule> {
    private val logger = LoggerFactory.getLogger(ScriptRuleCompiler::class.java)

    override fun compile(config: RuleConfig): Rule? {
        if (config.script.isBlank()) {
            logger.warn("Rejecting blank script rule: {}", config.ruleId)
            return null
        }
        if (config.script.length > MAX_SCRIPT_LENGTH) {
            logger.warn("Rejecting oversized script rule {} ({} chars > {})",
                config.ruleId, config.script.length, MAX_SCRIPT_LENGTH)
            return null
        }
        return try {
            val expression = sandboxEngine.compile(config.script, true)
            val evaluator = ScriptExprEvaluator(expression)
            ScriptRule(
                config = config,
                scriptEvaluator = evaluator
            )
        } catch (e: Exception) {
            logger.error("Failed to compile rule {}: {}", config.ruleId, e.message, e)
            null
        }
    }

    companion object {
        const val MAX_SCRIPT_LENGTH = 65_536
        const val MAX_LOOP_COUNT = 10_000
        private const val EXPRESSION_CACHE_CAPACITY = 1_024

        private val DISALLOWED_FUNCTIONS = listOf(
            "load", "require", "eval", "use", "print", "println", "p", "pst"
        )

        /**
         * Isolated sandboxed AviatorScript runtime:
         * - Disables `new` object instantiation, `use`/module imports, static Java field/method access,
         *   and internal vars reflection.
         * - Sets an empty `ALLOWED_CLASS_SET` to prevent arbitrary Java class calls.
         * - Enforces `MAX_LOOP_COUNT` to abort infinite/runaway loops promptly.
         * - Bounds expression cache via LRU to prevent Metaspace growth.
         */
        internal val sandboxEngine: AviatorEvaluatorInstance = AviatorEvaluator.newInstance().apply {
            setOption(
                Options.FEATURE_SET,
                Feature.asSet(
                    Feature.Assignment,
                    Feature.Return,
                    Feature.If,
                    Feature.ForLoop,
                    Feature.WhileLoop,
                    Feature.Let,
                    Feature.LexicalScope,
                    Feature.Lambda,
                    Feature.Fn
                )
            )
            setOption(Options.ALLOWED_CLASS_SET, emptySet<Class<*>>())
            setOption(Options.MAX_LOOP_COUNT, MAX_LOOP_COUNT)
            useLRUExpressionCache(EXPRESSION_CACHE_CAPACITY)
            DISALLOWED_FUNCTIONS.forEach { removeFunction(it) }
        }
    }
}
