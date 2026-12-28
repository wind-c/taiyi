package com.wind.taiyi.verticles.api

import com.wind.taiyi.utils.awaitStorageOperation
import com.wind.taiyi.utils.configureTls
import com.wind.taiyi.config.ApiConfig
import com.wind.taiyi.config.MetricsConfig
import com.wind.taiyi.auth.AuthResult
import com.wind.taiyi.auth.LocalStorageAuth
import com.wind.taiyi.auth.UserRoles
import com.wind.taiyi.exception.rethrowIfCancelledOrOverloaded
import com.wind.taiyi.Application
import com.wind.taiyi.exception.GlobalExceptionHandler
import com.wind.taiyi.exception.TaiyiException
import com.wind.taiyi.exception.ErrorCode
import com.wind.taiyi.exception.AuthException
import com.wind.taiyi.storage.AuthDataManager
import com.wind.taiyi.storage.LoginAuthStorage
import io.vertx.core.Vertx
import io.vertx.core.http.HttpServer
import io.vertx.core.http.HttpServerOptions
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.ext.web.handler.StaticHandler
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.ext.web.Router
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.handler.BodyHandler
import io.vertx.ext.web.handler.CorsHandler
import io.vertx.ext.web.handler.JWTAuthHandler
import io.vertx.ext.auth.jwt.JWTAuth
import io.vertx.ext.auth.jwt.JWTAuthOptions
import io.vertx.ext.auth.JWTOptions
import io.vertx.core.json.JsonObject
import io.vertx.core.buffer.Buffer
import io.vertx.kotlin.coroutines.CoroutineEventBusSupport
import io.vertx.kotlin.coroutines.CoroutineRouterSupport
import kotlinx.coroutines.CompletableJob
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.job
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory

/**
 * Provides REST API for MQTT broker management
 * Includes authentication, user management, cluster monitoring,
 * and rule engine CRUD (proxy to EventBus)
 */
class ApiServerVerticle(private val nanoTime: () -> Long = System::nanoTime) : CoroutineVerticle(), CoroutineRouterSupport, CoroutineEventBusSupport{
    private val logger = LoggerFactory.getLogger(ApiServerVerticle::class.java)

    private companion object {
        const val DEFAULT_BODY_LIMIT_BYTES = 1_048_576L
        const val RATE_LIMIT_CHARGED = "taiyi.api.rate.limit.charged"
    }

    private lateinit var jwtAuth: JWTAuth
    private lateinit var localStorageAuth: LocalStorageAuth
    private lateinit var apiConfig: ApiConfig
    private lateinit var authDataManager: AuthDataManager
    private lateinit var requestRateLimiter: ApiRequestRateLimiter
    private lateinit var requestJob: CompletableJob
    private lateinit var requestScope: CoroutineScope
    private var httpServer: HttpServer? = null
    private var authConsumer: MessageConsumer<Map<String, Any>>? = null
    private var metricsClient: WebClient? = null
    private var accepting = true

    override suspend fun start() {
        requestJob = SupervisorJob(coroutineContext.job)
        requestScope = CoroutineScope(coroutineContext + requestJob)
        try {
            startServer()
        } catch (failure: Exception) {
            val cleanup = runCatching { stop() }.exceptionOrNull()
            coroutineContext.job.cancel()
            if (cleanup != null) throw IllegalStateException("API startup and rollback failed", failure).apply {
                addSuppressed(cleanup)
            }
            throw failure
        }
    }

    private suspend fun startServer() {
        logger.info("Starting ApiServerVerticle...")

        val config = ApiConfig.fromJson(config)
        apiConfig = config

        // Setup JWT authentication
        setupJwtAuth(config)
        requestRateLimiter = ApiRequestRateLimiter.configure(vertx, config.rateLimit, nanoTime)
        localStorageAuth = LocalStorageAuth(Application.storageManager)
        authDataManager = AuthDataManager(Application.storageManager)
        metricsClient = WebClient.create(vertx)

        // Setup HTTP server and routes
        val router = createRouter(config)

        val options = HttpServerOptions()
        options.configureTls(config.ssl)
        val server = vertx.createHttpServer(options).requestHandler(router)
        httpServer = server
        withContext(NonCancellable) { server.listen(config.port).coAwait() }

        logger.info("API server listening on port ${server.actualPort()}")

        // Setup EventBus consumers
        setupEventBusConsumers()
        authConsumer?.completion()?.coAwait()

        logger.info("ApiServerVerticle started successfully")
    }

    override suspend fun stop() = withContext(NonCancellable) {
        accepting = false
        val failures = mutableListOf<Throwable>()
        runCatching { authConsumer?.unregister()?.coAwait() }.onFailure { failures.add(it) }
        authConsumer = null
        // Cancel network waits; storage awaits retain ownership of their physical work.
        if (::requestJob.isInitialized) {
            requestJob.cancel()
        }
        runCatching { metricsClient?.close() }.onFailure { failures.add(it) }
        metricsClient = null
        if (::requestJob.isInitialized) {
            requestJob.join()
        }
        runCatching { httpServer?.close()?.coAwait() }.onFailure { failures.add(it) }
        httpServer = null
        if (failures.isNotEmpty()) throw IllegalStateException("Failed to stop API server", failures.first()).apply {
            failures.drop(1).forEach { addSuppressed(it) }
        }
    }

    private fun setupJwtAuth(config: ApiConfig) {
        val errors = config.jwt.validationErrors()
        require(errors.isEmpty()) { errors.joinToString("; ") }
        val jwtConfig = JWTAuthOptions().apply {
            jwtOptions = JWTOptions().setIssuer(config.jwt.issuer)
                .setAudience(listOf(config.jwt.audience))
                .setLeeway(0).setIgnoreExpiration(false)
            addPubSecKey(io.vertx.ext.auth.PubSecKeyOptions().apply {
              algorithm = config.jwt.algorithm
              buffer = Buffer.buffer(config.jwt.secret)
            })
        }
        jwtAuth = ManagementJwtAuth(JWTAuth.create(vertx, jwtConfig))
    }

    private fun createRouter(config: ApiConfig): Router {
        val router = Router.router(vertx)
        router.route().handler { ctx ->
            if (accepting) ctx.next() else ctx.response().setStatusCode(503).end()
        }

        // Add CORS and body handler
        if (config.cors.enabled) {
            router.route().handler(buildCorsHandler(config))
        }
        router.route("/api/*").handler { ctx ->
            if (ctx.get<Boolean>(RATE_LIMIT_CHARGED) == true) {
                ctx.next()
            } else {
                ctx.put(RATE_LIMIT_CHARGED, true)
                val retryAfter = requestRateLimiter.tryAcquire()
                if (retryAfter == 0L) ctx.next()
                else GlobalExceptionHandler.rejectRateLimitedRequest(ctx, retryAfter)
            }
        }
        router.route().handler(BodyHandler.create().setBodyLimit(DEFAULT_BODY_LIMIT_BYTES))

        // ==================== Public endpoints (no JWT) ====================

        // Auth endpoint
        router.post("/api/auth").coHandler(requestJob) { ctx ->
            handleAuthentication(ctx)
        }

        // Bootstrap admin endpoint (only when no users exist)
        router.post("/api/bootstrap/admin").coHandler(requestJob) { ctx ->
            handleBootstrapAdmin(ctx)
        }

        // Public POST handlers above terminate their response. Every remaining API
        // request must authenticate and authorize before any management handler runs.
        val jwtHandler = JWTAuthHandler.create(jwtAuth)
        router.route("/api/*").handler(jwtHandler).coHandler(requestJob) { ctx ->
            val principal = ctx.user()?.principal()
            val id = principal?.getValue("sub") as? String
            val username = principal?.getValue("username") as? String
            if (id.isNullOrBlank() || username.isNullOrBlank()) {
                throw AuthException(ErrorCode.INVALID_CREDENTIALS, "Invalid management identity")
            }
            val user = try {
                awaitApiStorage { Application.storageManager.loginAuthStorage.getUserById(id) }
            } catch (failure: Exception) {
                failure.rethrowIfCancelledOrOverloaded()
                throw TaiyiException(ErrorCode.STORAGE_ERROR, "Management authorization storage operation failed", failure)
            }
            if (user == null || !user.isActive || user.username != username) {
                throw AuthException(ErrorCode.INVALID_CREDENTIALS, "Invalid management identity")
            }
            if (UserRoles.ADMIN !in user.roles.orEmpty()) {
                throw TaiyiException(ErrorCode.PERMISSION_DENIED, "Administrator role required")
            }
            ctx.next()
        }

        // ==================== User management (legacy endpoints) ====================
        router.get("/api/health/details").coHandler(requestJob) { ctx ->
            handleHealthDetails(ctx)
        }

        router.get("/api/user/:clientId/status").coHandler(requestJob) { ctx ->
            handleUserStatus(ctx)
        }
        router.post("/api/user/:clientId/kick").coHandler(requestJob) { ctx ->
            handleKickUser(ctx)
        }

        // ==================== Cluster ====================
        router.get("/api/cluster/nodes").coHandler(requestJob) { ctx ->
            handleClusterNodes(ctx)
        }

        // ==================== Management API Routers (Dashboard) ====================
        // Vert.x 5: route("/path/*").subRouter() replaces mountSubRouter()
        router.route("/api/devices/*").subRouter(DevicesRouter.create(vertx, requestScope))
        router.route("/api/auth/*").subRouter(AuthRouter.create(vertx, authDataManager, requestScope))
        router.route("/api/acl/*").subRouter(AclRouter.create(vertx, authDataManager, requestScope))

        val metricsConfig = loadMetricsConfig()
        val prometheusHost = metricsConfig?.host ?: "localhost"
        val prometheusPort = metricsConfig?.port ?: 9090
        router.route("/api/metrics/*").subRouter(MetricsRouter.create(vertx, prometheusPort, prometheusHost,
            requestScope, requireNotNull(metricsClient)))

        // ==================== Rules Engine REST API (Dashboard) ====================
        router.route("/api/connectors/*").subRouter(ConnectorRouter.create(vertx, requestScope))
        router.route("/api/actions/*").subRouter(ActionRouter.create(vertx, requestScope))
        router.route("/api/rules/*").subRouter(RuleRouter.create(vertx, requestScope))

        // Add explicit routes for base paths (without trailing slash)
        // Vert.x /* wildcard requires at least one character after the slash
        router.route("/api/connectors").handler { ctx ->
            ctx.reroute("/api/connectors/")
        }
        router.route("/api/actions").handler { ctx ->
            ctx.reroute("/api/actions/")
        }
        router.route("/api/rules").handler { ctx ->
            ctx.reroute("/api/rules/")
        }

        // ==================== Dashboard Static Files ====================
        // Serve dashboard static files
        router.route("/dashboard").handler { ctx ->
            ctx.reroute("/dashboard/index.html")
        }
        router.route("/dashboard/*").handler(
            StaticHandler.create("dashboard").setIndexPage("index.html")
        )
        // SPA fallback - return dashboard for non-API routes
        router.routeWithRegex("^(?!/api).*").handler { ctx ->
            val path = ctx.normalizedPath()
            if (!path.startsWith("/api") && !path.startsWith("/dashboard")) {
                ctx.reroute("/dashboard/index.html")
            } else {
                ctx.next()
            }
        }

        // Failure handle
        router.route().failureHandler { ctx ->
            GlobalExceptionHandler.handleRouteFailure(ctx)
        }

        return router
    }

    private fun loadMetricsConfig(): MetricsConfig? {
        return Application.config.metrics
    }

    // ==================== Bootstrap Admin ====================

    private suspend fun handleBootstrapAdmin(ctx: io.vertx.ext.web.RoutingContext) {
        val body = ctx.body().asJsonObject()
            ?: throw TaiyiException(ErrorCode.INVALID_PARAMETER, "Invalid request body")

        val username = body.getValue("username") as? String
            ?: throw TaiyiException(ErrorCode.INVALID_PARAMETER, "Username is required")
        val password = body.getValue("password") as? String
            ?: throw TaiyiException(ErrorCode.INVALID_PARAMETER, "Password is required")

        val success = authDataManager.bootstrapAdmin(username, password)
        if (success) {
            logger.info("Bootstrap admin user created: $username")
            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonObject()
                    .put("success", true)
                    .put("username", username)
                    .encode())
        } else {
            ctx.response()
                .setStatusCode(409)
                .putHeader("content-type", "application/json")
                .end(JsonObject()
                    .put("success", false)
                    .put("error", "Bootstrap already completed")
                    .encode())
        }
    }

    // ==================== Existing handlers ====================

    private fun buildCorsHandler(config: ApiConfig): CorsHandler {
        val cors = config.cors
        val handler = CorsHandler.create()
        cors.allowedOrigins.forEach { origin ->
            handler.addOrigin(origin)
        }
        cors.allowedMethods.forEach { method ->
            handler.allowedMethod(io.vertx.core.http.HttpMethod.valueOf(method))
        }
        cors.allowedHeaders.forEach { header ->
            handler.allowedHeader(header)
        }
        handler.allowCredentials(cors.allowCredentials)
        handler.maxAgeSeconds(cors.maxAge)
        return handler
    }

    private suspend fun handleAuthentication(ctx: io.vertx.ext.web.RoutingContext) {
        val body = ctx.body().asJsonObject()
            ?: throw TaiyiException(ErrorCode.INVALID_PARAMETER, "Invalid request body")

        val username = body.getString("username")
            ?: throw TaiyiException(ErrorCode.INVALID_PARAMETER, "Username is required")
        val password = body.getString("password")
            ?: throw TaiyiException(ErrorCode.INVALID_PARAMETER, "Password is required")

        val user = if (username.isBlank() || password.isBlank()) null
            else localStorageAuth.authenticateUser(username, password)
        if (user == null) {
            throw AuthException(
                ErrorCode.INVALID_CREDENTIALS,
                "Invalid username or password"
            )
        }

        try {
            // Generate JWT token
            val token = jwtAuth.generateToken(
                JsonObject().put("username", username).put("sub", requireNotNull(user.id)),
                JWTOptions()
                    .setAlgorithm(apiConfig.jwt.algorithm)
                    .setIssuer(apiConfig.jwt.issuer)
                    .setAudience(listOf(apiConfig.jwt.audience))
                    .setExpiresInSeconds((apiConfig.jwt.expirationTime / 1000).toInt())
            )

            // Get available cluster nodes
            val clusterNodes = if (UserRoles.ADMIN in user.roles.orEmpty()) getAvailableClusterNodes() else emptyList()

            ctx.response()
                .putHeader("content-type", "application/json")
                .end(JsonObject()
                    .put("success", true)
                    .put("token", token)
                    .put("clusterNodes", clusterNodes)
                    .encode())
        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            throw TaiyiException(ErrorCode.UNKNOWN_ERROR, "Error generating JWT token", e)
        }
    }

    private suspend fun handleHealthDetails(ctx: io.vertx.ext.web.RoutingContext) {
        val result = try {
            vertx.eventBus().request<JsonObject>(HealthCheckVerticle.DETAILS_ADDRESS, JsonObject(),
                DeliveryOptions().setLocalOnly(true)).coAwait().body()
        } catch (failure: ReplyException) {
            ctx.response().setStatusCode(if (failure.failureType() == ReplyFailure.NO_HANDLERS) 404 else 503)
                .putHeader("Content-Type", "application/json").putHeader("Cache-Control", "no-store")
                .end(JsonObject().put("status", "DOWN").encode()).coAwait()
            return
        }
        ctx.response().setStatusCode(if (result.getString("status") == "UP") 200 else 503)
            .putHeader("Content-Type", "application/json").putHeader("Cache-Control", "no-store")
            .end(result.encode()).coAwait()
    }

    private suspend fun handleUserStatus(ctx: io.vertx.ext.web.RoutingContext) {
        val status = ClientManagementRequests.status(vertx, ctx.pathParam("clientId"))
        ctx.response().putHeader("content-type", "application/json").end(status.encode())
    }

    private suspend fun handleKickUser(ctx: io.vertx.ext.web.RoutingContext) {
        ClientManagementRequests.kick(vertx, ctx.pathParam("clientId"))
        ctx.response().putHeader("content-type", "application/json")
            .end(JsonObject().put("success", true).encode())
    }

    private suspend fun handleClusterNodes(ctx: io.vertx.ext.web.RoutingContext) {
        try {
            val nodes = getAvailableClusterNodes()

            ctx.response()
              .putHeader("content-type", "application/json")
              .end(JsonObject().put("nodes", nodes).encode())

        } catch (e: Exception) {
            e.rethrowIfCancelledOrOverloaded()
            throw TaiyiException(ErrorCode.UNKNOWN_ERROR, "Error getting cluster nodes", e)
        }
    }

    private fun setupEventBusConsumers() {
        // Consumer for authentication requests from connection verticle
        authConsumer = vertx.eventBus().coConsumer<Map<String, Any>>("api.auth", requestJob) { message ->
            if (!accepting) {
                message.fail(503, "API server is stopping")
                return@coConsumer
            }
            val authData = message.body()
            val username = authData["username"] as? String
            val password = authData["password"] as? String

            val isValid = validateCredentials(username, password)
            message.reply(isValid)
        }
    }

    private suspend fun validateCredentials(username: String?, password: String?): Boolean {
        if (username.isNullOrBlank() || password.isNullOrBlank()) {
            return false
        }

        return when (localStorageAuth.authenticate(username, password)) {
            AuthResult.SUCCESS -> true
            else -> false
        }
    }

    private suspend fun getAvailableClusterNodes(): List<JsonObject> {
        return resolveClusterNodes(vertx, apiConfig.port)
    }

}

/** Keep API requests responsible for their physical storage task until it finishes. */
internal suspend fun <T> awaitApiStorage(block: () -> T): T = awaitStorageOperation(block)
