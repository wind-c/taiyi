package com.wind.taiyi.exception

import com.wind.taiyi.utils.BlockingTaskRejectedException
import io.vertx.core.json.DecodeException
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.RoutingContext
import io.vertx.ext.web.handler.HttpException
import kotlinx.coroutines.CancellationException
import org.slf4j.LoggerFactory

/**
 * 全局异常处理器
 * 提供统一的 HTTP API 异常处理和日志记录
 */
object GlobalExceptionHandler {
    private val logger = LoggerFactory.getLogger(GlobalExceptionHandler::class.java)

    /** Expected admission rejection must not allocate an exception or flood warning logs. */
    internal fun rejectRateLimitedRequest(ctx: RoutingContext, retryAfterSeconds: Long) {
        ctx.response().putHeader("Retry-After", retryAfterSeconds.toString())
        sendErrorResponse(ctx, ErrorCode.RATE_LIMIT_EXCEEDED.httpStatus,
            createErrorResponse(ErrorCode.RATE_LIMIT_EXCEEDED, ErrorCode.RATE_LIMIT_EXCEEDED.defaultMessage))
    }

    /**
     * 处理路由异常
     * 用于 Vert.x Router 的 failureHandler
     */
    fun handleRouteFailure(ctx: RoutingContext) {
        val originalFailure = ctx.failure()
        val failure = originalFailure?.findCause { it is BlockingTaskRejectedException } ?: originalFailure
        val statusCode = ctx.statusCode().takeIf { it > 0 }

        val (httpStatus, response) = when (failure) {
            is BlockingTaskRejectedException -> {
                logger.debug("Blocking task rejected: path={}", ctx.normalizedPath())
                if (!ctx.response().ended()) ctx.response().putHeader("Retry-After", "1")
                ErrorCode.SERVICE_OVERLOADED.httpStatus to createErrorResponse(
                    ErrorCode.SERVICE_OVERLOADED,
                    ErrorCode.SERVICE_OVERLOADED.defaultMessage
                )
            }
            is TaiyiException -> {
                logException(failure, ctx)
                failure.errorCode.httpStatus to failure.toApiResponse()
            }
            is IllegalArgumentException -> {
                logger.warn("Invalid argument: ${failure.message}", failure)
                400 to createErrorResponse(
                    ErrorCode.INVALID_PARAMETER,
                    failure.message ?: "Invalid argument"
                )
            }
            is IllegalStateException -> {
                logger.warn("Invalid state: ${failure.message}", failure)
                409 to createErrorResponse(
                    ErrorCode.UNKNOWN_ERROR,
                    failure.message ?: "Invalid state"
                )
            }
            is SecurityException -> {
                logger.warn("Security violation: ${failure.message}", failure)
                403 to createErrorResponse(
                    ErrorCode.PERMISSION_DENIED,
                    failure.message ?: "Access denied"
                )
            }
            // Vert.x 认证/鉴权 handler 通过 HttpException 表达 HTTP 语义
            // （如 JWTAuthHandler 的 401）。之前统一落到 500，会把“未认证”
            // 误报成服务端故障。
            is HttpException -> {
                val code = failure.statusCode.takeIf { it in 400..599 } ?: 500
                if (code >= 500) {
                    logger.error("HTTP error: status=$code, path=${ctx.normalizedPath()}", failure)
                } else {
                    logger.warn("HTTP error: status=$code, path=${ctx.normalizedPath()}, message=${failure.message}")
                }
                code to createErrorResponse(
                    mapStatusCodeToErrorCode(code),
                    failure.message ?: getDefaultMessageForStatus(code)
                )
            }
            // 请求体不是合法 JSON 属于客户端错误，应返回 400 而不是 500
            is DecodeException -> {
                logger.warn("Malformed JSON body: path=${ctx.normalizedPath()}, message=${failure.message}")
                400 to createErrorResponse(
                    ErrorCode.INVALID_PARAMETER,
                    "Malformed JSON request body"
                )
            }
            null -> {
                // 没有异常对象，根据状态码处理
                val code = statusCode ?: 500
                logger.warn("HTTP error without exception: status=$code, path=${ctx.normalizedPath()}")
                code to createErrorResponse(
                    mapStatusCodeToErrorCode(code),
                    getDefaultMessageForStatus(code)
                )
            }
            else -> {
                // 未知异常
                logger.error("Unhandled exception: ${failure.message}", failure)
                500 to createErrorResponse(
                    ErrorCode.UNKNOWN_ERROR,
                    "Internal server error"
                )
            }
        }

        sendErrorResponse(ctx, httpStatus, response)
    }

    /**
     * 记录异常日志
     */
    private fun logException(exception: TaiyiException, ctx: RoutingContext) {
        val logMessage = buildString {
            append("TaiyiException occurred: ")
            append("errorCode=${exception.errorCode.name}, ")
            append("message=${exception.message}, ")
            append("path=${ctx.normalizedPath()}, ")
            append("method=${ctx.request().method()}")

            // 添加特定异常的额外信息
            when (exception) {
                is AuthException -> append(", mqttReturnCode=${exception.mqttReturnCode}")
                is StorageException -> append(", cacheName=${exception.cacheName}")
                is RuleEngineException -> append(", ruleId=${exception.ruleId}")
                is MessageProcessingException -> append(", messageId=${exception.messageId}, topic=${exception.topic}")
                is ClusterException -> append(", nodeId=${exception.nodeId}")
                is ConnectorException -> append(", connectorId=${exception.connectorId}, type=${exception.connectorType}")
            }
        }

        when {
            exception.errorCode.httpStatus >= 500 -> logger.error(logMessage, exception.cause ?: exception)
            exception.errorCode.httpStatus >= 400 -> logger.warn(logMessage)
            else -> logger.info(logMessage)
        }
    }

    /**
     * 创建错误响应
     */
    private fun createErrorResponse(errorCode: ErrorCode, message: String): Map<String, Any?> = mapOf(
        "success" to false,
        "errorCode" to errorCode.code,
        "errorType" to errorCode.name,
        "message" to message,
        "timestamp" to System.currentTimeMillis()
    )

    /**
     * 发送错误响应
     */
    private fun sendErrorResponse(ctx: RoutingContext, httpStatus: Int, response: Map<String, Any?>) {
        if (!ctx.response().ended()) {
            ctx.response()
                .setStatusCode(httpStatus)
                .putHeader("Content-Type", "application/json")
                .end(JsonObject(response).encode())
        }
    }

    /**
     * HTTP 状态码映射到错误码
     */
    private fun mapStatusCodeToErrorCode(statusCode: Int): ErrorCode = when (statusCode) {
        400 -> ErrorCode.INVALID_PARAMETER
        401 -> ErrorCode.AUTH_FAILED
        403 -> ErrorCode.PERMISSION_DENIED
        404 -> ErrorCode.RESOURCE_NOT_FOUND
        429 -> ErrorCode.RATE_LIMIT_EXCEEDED
        504 -> ErrorCode.OPERATION_TIMEOUT
        else -> ErrorCode.UNKNOWN_ERROR
    }

    /**
     * 获取默认错误消息
     */
    private fun getDefaultMessageForStatus(statusCode: Int): String = when (statusCode) {
        400 -> "Bad request"
        401 -> "Unauthorized"
        403 -> "Forbidden"
        404 -> "Not found"
        429 -> "Too many requests"
        500 -> "Internal server error"
        502 -> "Bad gateway"
        503 -> "Service unavailable"
        504 -> "Gateway timeout"
        else -> "Request failed"
    }
}

/** Keep request cancellation and storage admission failures out of fallback handlers. */
internal fun Throwable.rethrowIfCancelledOrOverloaded() {
    findCause { it is CancellationException || it is BlockingTaskRejectedException }?.let { throw it }
}

private fun Throwable.findCause(predicate: (Throwable) -> Boolean): Throwable? {
    val visited = mutableSetOf<Throwable>()
    var current: Throwable? = this
    while (current != null && visited.add(current)) {
        if (predicate(current)) return current
        current = current.cause
    }
    return null
}

/**
 * 异常处理扩展函数
 * 用于在协程中安全执行操作并统一处理异常
 */
inline fun <T> runCatchingTaiyi(
    errorCode: ErrorCode = ErrorCode.UNKNOWN_ERROR,
    errorMessage: String = errorCode.defaultMessage,
    block: () -> T
): Result<T> {
    return try {
        Result.success(block())
    } catch (e: TaiyiException) {
        Result.failure(e)
    } catch (e: Exception) {
        Result.failure(TaiyiException(errorCode, errorMessage, e))
    }
}

/**
 * 协程异常处理扩展
 */
suspend inline fun <T> runSuspendCatchingTaiyi(
    errorCode: ErrorCode = ErrorCode.UNKNOWN_ERROR,
    errorMessage: String = errorCode.defaultMessage,
    crossinline block: suspend () -> T
): Result<T> {
    return try {
        Result.success(block())
    } catch (e: TaiyiException) {
        Result.failure(e)
    } catch (e: Exception) {
        Result.failure(TaiyiException(errorCode, errorMessage, e))
    }
}
