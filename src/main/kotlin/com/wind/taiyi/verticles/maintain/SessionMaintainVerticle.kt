package com.wind.taiyi.verticles.maintain

import com.wind.taiyi.Application
import com.wind.taiyi.chain.DurablePublishContext
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.DurablePublicationJson
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.currentMessage
import com.wind.taiyi.codec.isExpired
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SessionOwnerHeaders
import com.wind.taiyi.common.TimeConstant
import com.wind.taiyi.storage.SessionConnectClaim
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.PublicationPrepareBatchItem
import com.wind.taiyi.storage.PublicationPreparedClaimBatch
import com.wind.taiyi.storage.PublicationSource
import com.wind.taiyi.storage.PublicationClaimBatch
import com.wind.taiyi.storage.PublicationDeliveryResult
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.common.SubscriptionTreeManager
import io.vertx.core.Future
import com.wind.taiyi.storage.SessionMaintenance
import com.wind.taiyi.storage.RetainedMaintenance
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.utils.awaitStorageOperation
import com.wind.taiyi.verticles.sharding.ClusterEventListener
import com.wind.taiyi.verticles.sharding.ignite.IgniteClusterEventListener
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import io.vertx.core.eventbus.Message
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.kotlin.coroutines.CoroutineEventBusSupport
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import org.slf4j.LoggerFactory

/** Owns session preparation, expiry cleanup and inflight retry/unsent-expiry maintenance. */
class SessionMaintainVerticle(
    private val clientManager: ClientManager = Application.clientManager,
    storageManagerOverride: StorageManager? = null,
    private val nodeId: String = Application.nodeId,
    private val clusterEventListenerOverride: ClusterEventListener? = null,
    private val subscriptionTreeManagerOverride: SubscriptionTreeManager? = null
) : CoroutineVerticle(), CoroutineEventBusSupport {
    private val logger = LoggerFactory.getLogger(SessionMaintainVerticle::class.java)
    private val storageManager = storageManagerOverride ?: Application.storageManager
    private lateinit var maintainInflightJob: Job
    private lateinit var maintenanceJob: Job
    private lateinit var retainedMaintenanceJob: Job
    private lateinit var requestJob: Job
    private var sessionMaintenance: SessionMaintenance? = null
    private var retainedMaintenance: RetainedMaintenance? = null
    private var clusterEventListener: ClusterEventListener? = null
    private val consumers = mutableListOf<MessageConsumer<*>>()
    private val publicationWake = Channel<Unit>(Channel.CONFLATED)
    private var stopping = false

    override suspend fun start() {
        try {
            // Record ownership before cancellation can resume the deployment's caller.
            withContext(NonCancellable) {
                sessionMaintenance = awaitBlockingUnordered { storageManager.ownedSessionStorage.openMaintenance() }
                retainedMaintenance = awaitBlockingUnordered { storageManager.retainedMessageStorage.openMaintenance() }
            }
            val listener = clusterEventListenerOverride ?: if (vertx.isClustered) IgniteClusterEventListener(vertx) else null
            listener?.let { current ->
                current.start(CoroutineScope(coroutineContext), {}, { identity ->
                    val maintenance = sessionMaintenance
                    if (maintenance != null) {
                        runCatching {
                            awaitStorageOperation {
                                maintenance.observeNodeFailure(identity.nodeId, identity.bootId, System.currentTimeMillis())
                            }
                        }.onFailure { failure ->
                            if (failure is CancellationException) throw failure
                            logger.warn("Failed to record failed session owner node {}", identity.nodeId, failure)
                        }
                    }
                })
                clusterEventListener = current
            }
            currentCoroutineContext().ensureActive()
            requestJob = SupervisorJob(coroutineContext[Job])
            consumers += vertx.eventBus().coConsumer<String>(EventBusAddress.MQTT_SESSION_PREPARE, requestJob) { message ->
                if (stopping) message.fail(503, "Session maintenance is stopping")
                else prepareSession(message)
            }
            consumers += vertx.eventBus().coConsumer<JsonObject>(EventBusAddress.publicationDeliveryAddr(nodeId), requestJob) { request ->
                if (stopping) request.fail(503, "Session maintenance is stopping")
                else {
                    val publication = DurablePublicationJson.decode(requireNotNull(request.body().getJsonObject("publication")))
                    val target = DurablePublicationJson.decodeTarget(requireNotNull(request.body().getJsonObject("target")))
                    val result = clientManager.acceptPublicationTargetLocally(publication, target, storageManager.ownedSessionStorage)
                    request.reply(JsonObject().put("result", result.name))
                }
            }
            consumers += vertx.eventBus().localConsumer<Any?>(EventBusAddress.MQTT_PUBLICATION_WAKE).handler { msg ->
                (msg.body() as? String)?.let { clientId ->
                    sessionMaintenance?.hintPublisher(clientId)
                }
                publicationWake.trySend(Unit)
            }
            consumers.forEach { it.completion().coAwait() }
            maintainInflightJob = launch {
                while (isActive) {
                    try {
                        delay(TimeConstant.RETRY_TASK_INTERVAL.toLong())
                        maintainOneRoundInflight()
                    } catch (failure: CancellationException) {
                        throw failure
                    } catch (failure: Exception) {
                        logger.error("Error in session maintenance task", failure)
                    }
                }
            }
            maintenanceJob = launch { runMaintenanceLoop() }
            retainedMaintenanceJob = launch {
                var continueScan = false
                while (isActive) {
                    try {
                        if (continueScan) yield()
                        else delay(TimeConstant.RETRY_TASK_INTERVAL.toLong())
                        val result = awaitStorageOperation {
                            checkNotNull(retainedMaintenance).step(MAX_RETAINED_SCAN_RECORDS)
                        }
                        continueScan = result.scanIncomplete
                        if (result.removed > 0 || result.failedRecords > 0) {
                            logger.debug("Retained expiry maintenance completed: scanned [{}], removed [{}], failed records [{}]",
                                result.scanned, result.removed, result.failedRecords)
                        }
                    } catch (failure: CancellationException) {
                        throw failure
                    } catch (failure: Exception) {
                        continueScan = false
                        logger.error("Error in retained expiry maintenance task", failure)
                    }
                }
            }
        } catch (failure: Throwable) {
            runCatching { stop() }.onFailure { if (it !== failure) failure.addSuppressed(it) }
            throw failure
        }
    }

    override suspend fun stop() {
        stopping = true
        withContext(NonCancellable) {
            val failures = mutableListOf<Throwable>()
            clusterEventListener?.let { listener ->
                runCatching { listener.stop() }.onFailure { failures.add(it) }
                clusterEventListener = null
            }
            consumers.forEach { consumer ->
                runCatching { consumer.unregister().coAwait() }.onFailure { failures.add(it) }
            }
            consumers.clear()
            val jobs = listOfNotNull(
                if (::maintainInflightJob.isInitialized) maintainInflightJob else null,
                if (::maintenanceJob.isInitialized) maintenanceJob else null,
                if (::retainedMaintenanceJob.isInitialized) retainedMaintenanceJob else null,
                if (::requestJob.isInitialized) requestJob else null
            )
            jobs.forEach { it.cancel() }
            jobs.joinAll()
            retainedMaintenance?.let { maintenance ->
                runCatching { awaitBlockingUnordered(waitForCapacity = true) { maintenance.close() } }
                    .onSuccess { retainedMaintenance = null }
                    .onFailure { failures.add(it) }
            }
            val maintenance = sessionMaintenance
            sessionMaintenance = null
            maintenance?.let {
                runCatching { awaitBlockingUnordered(waitForCapacity = true) { it.close() } }
                    .onFailure { failures.add(it) }
            }
            if (failures.isNotEmpty()) {
                throw IllegalStateException("Failed to stop session maintenance", failures.first()).apply {
                    failures.drop(1).forEach { addSuppressed(it) }
                }
            }
        }
    }

    private suspend fun runMaintenanceLoop() {
        var continuePublications = false
        var claimedInPass = false
        val sweepIntervalNanos = TimeConstant.RETRY_TASK_INTERVAL.toLong() * 1_000_000
        var nextSweepAtNanos = System.nanoTime() + sweepIntervalNanos
        while (isActive) {
            try {
                if (continuePublications) {
                    yield()
                } else {
                    // Periodic scans still recover work after restart or a missed wake.
                    val remainingNanos = nextSweepAtNanos - System.nanoTime()
                    val waitMillis = ((remainingNanos + 999_999) / 1_000_000).coerceAtLeast(1)
                    withTimeoutOrNull(waitMillis) { publicationWake.receive() }
                }
                val maintenance = checkNotNull(sessionMaintenance)
                if (System.nanoTime() - nextSweepAtNanos >= 0) {
                    val result = try {
                        awaitStorageOperation {
                            maintenance.step(MAX_MAINTENANCE_HEADERS, MAX_MAINTENANCE_CLEANUP_ENTRIES,
                                MAX_MAINTENANCE_CHILD_RECORDS)
                        }
                    } finally {
                        nextSweepAtNanos = System.nanoTime() + sweepIntervalNanos
                    }
                    if (!Application.isCluster && result.retiredIdentities.isNotEmpty()) {
                        val tree = subscriptionTreeManagerOverride ?: runCatching { Application.subTreeManager }.getOrNull()
                        tree?.retirePersistentSessions(result.retiredIdentities)
                    }
                    if (result.failedRecords > 0) {
                        logger.warn("Session expiry maintenance reported [{}] failed records", result.failedRecords)
                    }
                    if (result.expiredClaims > 0 || result.compensatedOwners > 0 || result.retiredSessions > 0 || result.processedRecords > 0 || result.failedRecords > 0) {
                        logger.debug("Session expiry maintenance completed: examined headers [{}], expired claims [{}], retired sessions [{}], " +
                            "compensated owners [{}], examined cleanup entries [{}], processed children [{}], removed children [{}], failed records [{}]",
                            result.examinedHeaders, result.expiredClaims, result.retiredSessions, result.compensatedOwners,
                            result.examinedCleanupEntries, result.processedRecords, result.removedRecords, result.failedRecords)
                    }
                }
                val batch = dispatchPublications()
                if (batch == null) {
                    continuePublications = false
                    claimedInPass = false
                } else {
                    // Earlier batches can unblock a FIFO head already examined by this pass.
                    claimedInPass = claimedInPass || batch.items.isNotEmpty()
                    continuePublications = batch.scanIncomplete || claimedInPass
                    if (!batch.scanIncomplete) claimedInPass = false
                }
            } catch (failure: CancellationException) {
                throw failure
            } catch (failure: Exception) {
                continuePublications = false
                claimedInPass = false
                logger.error("Error in session expiry maintenance task", failure)
            }
        }
    }

    private suspend fun prepareSession(message: Message<String>) {
        val clientId = message.body()
        try {
            val present = clientManager.withSessionPreparation(clientId) {
                val client = requireNotNull(clientManager.getClient(clientId)) { "Connection is no longer current" }
                check(message.headers()["taiyi.connectionId"] == client.connectionId) { "Stale session preparation" }
                check(client.sessionOwner == null) { "Session ownership is already bound" }
                prepareSession(client)
            }
            currentCoroutineContext().ensureActive()
            message.reply(present)
        } catch (failure: CancellationException) {
            message.fail(1, "Session preparation cancelled")
            throw failure
        } catch (failure: Exception) {
            logger.warn("Client: $clientId - Session preparation failed", failure)
            message.fail(1, failure.message ?: "Session preparation failed")
        }
    }

    private suspend fun prepareSession(client: MqttClient): Boolean {
        val storage = storageManager.ownedSessionStorage
        var pendingClaim: SessionConnectClaim? = null
        try {
            // Record the committed claim before a cancellation can resume its caller. Shutdown
            // must wait for the physical worker, then abandon that exact claim if necessary.
            withContext(NonCancellable) {
                pendingClaim = awaitBlockingUnordered {
                    checkCurrentClient(client)
                    storage.beginConnect(client.connectRequest(nodeId, storageManager.nodeBootId))
                }
            }
            currentCoroutineContext().ensureActive()
            checkCurrentClient(client)
            val claim = requireNotNull(pendingClaim)
            claim.predecessor?.let { predecessor ->
                var failureCompensated = false
                val acknowledged = try {
                    vertx.eventBus().request<Boolean>(
                        EventBusAddress.sessionHandoffAddr(predecessor.nodeId, predecessor.nodeBootId),
                        client.clientId,
                        SessionOwnerHeaders.options(predecessor, TimeConstant.EVENTBUS_REQUEST_TIMEOUT)
                    ).coAwait().body()
                } catch (failure: ReplyException) {
                    if (failure.failureType() !in setOf(ReplyFailure.TIMEOUT, ReplyFailure.NO_HANDLERS)) throw failure
                    val compensated = runCatching {
                        withContext(NonCancellable) {
                            awaitBlockingUnordered { storage.confirmOwnerFailure(claim, predecessor) }
                        }
                    }.getOrElse { compensationFailure ->
                        failure.addSuppressed(compensationFailure)
                        throw failure
                    }
                    if (!compensated) throw failure
                    failureCompensated = true
                    true
                }
                // Timeout and NO_HANDLERS are only a trigger for the storage-backed cluster
                // membership proof; they never establish predecessor failure by themselves.
                check(acknowledged == true) { "Previous session owner has not confirmed physical close" }
                if (acknowledged && !failureCompensated) {
                    // A transport acknowledgement proves physical close. A failure compensation
                    // has already committed its own marker and must not be overwritten by the
                    // normal handoff marker.
                    withContext(NonCancellable) {
                        awaitBlockingUnordered { storage.confirmHandoff(claim, predecessor) }
                    }
                }
                currentCoroutineContext().ensureActive()
            }
            checkCurrentClient(client)
            val connected = withContext(NonCancellable) {
                val activated = awaitBlockingUnordered {
                    checkCurrentClient(client)
                    storage.activate(claim)
                }
                // An activated owner must remain visible to CONNECT's failure/close path even
                // when cancellation or replacement happens while activation is in storage.
                client.installRestoredOutbound(activated.snapshot.outbound)
                client.bindSessionOwner(activated.owner, storage)
                client.session.apply {
                    subscriptions.putAll(activated.snapshot.subscriptions.associate { it.topicFilter to it.to() })
                    subscriptionIds.putAll(activated.snapshot.subscriptions.mapNotNull {
                        record -> record.subscriptionIdentifier?.let { record.topicFilter to it }
                    })
                    // Topic Alias belongs to this network connection; it is never restored.
                }
                activated
            }
            currentCoroutineContext().ensureActive()
            checkCurrentClient(client)
            return connected.sessionPresent
        } catch (failure: Throwable) {
            pendingClaim?.let { claim ->
                withContext(NonCancellable) {
                    runCatching {
                        awaitBlockingUnordered(waitForCapacity = true) { storage.abandon(claim) }
                    }.onFailure { failure.addSuppressed(it) }
                }
            }
            throw failure
        }
    }

    private fun checkCurrentClient(client: MqttClient) {
        check(clientManager.getClient(client.clientId) === client) { "Connection is no longer current" }
    }

    private suspend fun maintainOneRoundInflight() {
        val currentTime = System.currentTimeMillis()
        val stats = MaintenanceStats()
        clientManager.getClients().forEach { client ->
            if (!client.isConnected()) return@forEach
            stats.totalProcessed++
            var expiryAttempts = 0
            try {
                client.getInflightMessages().forEach { message ->
                    when {
                        message.isMessageExpired() || client.isUnsentOutboundExpired(message, currentTime) -> {
                            // Bound physical cleanup per client without starving later clients.
                            if (expiryAttempts < MAX_MAINTENANCE_CHILD_RECORDS) {
                                expiryAttempts++
                                if (client.expireInflight(message.messageId).coAwait()) stats.expiredMessageCount++
                            }
                        }
                        shouldRetryMessage(message, currentTime) -> {
                            if (message.retryCount >= TimeConstant.MAX_RETRY_COUNT) {
                                logger.warn("Client: ${client.clientId} - Message ${message.messageId} exceeded max retry count")
                                client.expireInflight(message.messageId).coAwait()
                            } else if (client.replayInflight(message).coAwait() >= 0) {
                                stats.retryCount++
                            }
                        }
                    }
                }
            } catch (failure: CancellationException) {
                throw failure
            } catch (failure: Exception) {
                logger.warn("Client: ${client.clientId} - Inflight maintenance failed", failure)
            }
        }
        if (stats.expiredMessageCount > 0 || stats.retryCount > 0) {
            logger.debug("Client maintenance completed: clients [{}], expired messages [{}], retried messages [{}]",
                stats.totalProcessed, stats.expiredMessageCount, stats.retryCount)
        }
    }

    /**
     * Claims durable publication work, publishes it through the same local/cluster fan-out path as a
     * normal broker publication, and only then records completion. A crashed maintainer leaves an
     * IN_FLIGHT lease that the next maintainer can reclaim after restart.
     */
    private suspend fun dispatchPublications(): PublicationClaimBatch? {
        // Main starts maintenance before restoring rules and opening ingress. Do not claim
        // recovered work until those consumers can accept it, or while Main is draining.
        config.getString("publicationReadinessAddress")?.let { address ->
            val readiness = vertx.eventBus().request<JsonObject>(address, JsonObject(),
                DeliveryOptions().setLocalOnly(true).setSendTimeout(PUBLICATION_EVENTBUS_TIMEOUT_MILLIS)).coAwait().body()
            if (readiness.getBoolean("ready") != true) return null
        }
        val maintenance = checkNotNull(sessionMaintenance)
        val combinedClaimPrepare = maintenance.supportsCombinedClaimPrepare()
        val tree = subscriptionTreeManagerOverride ?: runCatching { Application.subTreeManager }.getOrNull()
        if (tree != null && combinedClaimPrepare) {
            val preparedBatch = awaitStorageOperation {
                maintenance.claimAndPreparePublicationsOrdered(System.currentTimeMillis(), MAX_PUBLICATION_SCAN_RECORDS,
                    MAX_PUBLICATIONS_PER_ROUND, PUBLICATION_LEASE_MILLIS, MAX_PUBLICATIONS_PER_PUBLISHER, nodeId) { publication ->
                    clientManager.collectPublicationCandidates(tree, publication)
                }
            }
            dispatchPublicationsProfiled(preparedBatch.items, preparedBatch.plans)
            return PublicationClaimBatch(preparedBatch.items, preparedBatch.scanned, preparedBatch.scanIncomplete)
        }
        val batch = awaitStorageOperation {
            if (combinedClaimPrepare) {
                maintenance.claimDuePublicationsOrdered(System.currentTimeMillis(), MAX_PUBLICATION_SCAN_RECORDS,
                    MAX_PUBLICATIONS_PER_ROUND, PUBLICATION_LEASE_MILLIS, MAX_PUBLICATIONS_PER_PUBLISHER)
            } else {
                maintenance.claimDuePublications(System.currentTimeMillis(), MAX_PUBLICATION_SCAN_RECORDS,
                    MAX_PUBLICATIONS_PER_ROUND, PUBLICATION_LEASE_MILLIS)
            }
        }
        dispatchPublicationsProfiled(batch.items, null)
        return batch
    }

    private suspend fun dispatchPublicationsProfiled(items: List<DurablePublication>,
        preparedPlans: Map<String, List<PublicationDeliveryTarget>?>?) {
        val (fastBatch, standardItems) = items.partition {
            it.source is PublicationSource.Qos2 &&
                !it.publication.isRetain &&
                it.extensions.handlers.isEmpty()
        }
        if (fastBatch.size > 1) {
            dispatchQos2FastBatch(fastBatch, preparedPlans)
        } else if (fastBatch.isNotEmpty()) {
            dispatchClaimedPublication(fastBatch[0])
        }
        if (standardItems.isNotEmpty()) {
            coroutineScope {
                standardItems.forEach { publication -> launch { dispatchClaimedPublication(publication) } }
            }
        }
    }

    private suspend fun dispatchQos2FastBatch(publications: List<DurablePublication>,
        prePreparedPlans: Map<String, List<PublicationDeliveryTarget>?>? = null) {
        val storage = storageManager.ownedSessionStorage
        val tree = subscriptionTreeManagerOverride ?: runCatching { Application.subTreeManager }.getOrNull()
        if (tree == null) {
            dispatchQos2GroupsSequentially(publications)
            return
        }

        val now = System.currentTimeMillis()
        val grouped = LinkedHashMap<String, ArrayList<DurablePublication>>()
        for (publication in publications) {
            grouped.getOrPut(publication.sourceOwner.clientId) { ArrayList() }.add(publication)
        }
        val plans = ArrayList<Qos2DispatchPlan>(grouped.size)
        for ((clientId, items) in grouped) {
            val plan = Qos2DispatchPlan(clientId)
            var leaseFailure: Exception? = null
            for (publication in items) {
                if (leaseFailure != null) {
                    plan.failures.add(publication to leaseFailure)
                } else if (publication.leaseUntilMillis - now <= 0) {
                    val failure = IllegalStateException("Publication lease has expired before dispatch")
                    leaseFailure = failure
                    plan.failures.add(publication to failure)
                } else {
                    plan.slots.add(Qos2DispatchSlot(publication, !publication.isExpired(now)))
                }
            }
            plans.add(plan)
        }

        val livePublications = plans.flatMap { plan -> plan.slots.filter { it.live }.map { it.publication } }
        val preparedByPublication = HashMap<String, List<PublicationDeliveryTarget>?>(livePublications.size)
        if (prePreparedPlans != null && livePublications.all { prePreparedPlans.containsKey(it.publicationId) }) {
            livePublications.forEach { publication ->
                preparedByPublication[publication.publicationId] = prePreparedPlans[publication.publicationId]
            }
        } else if (livePublications.isNotEmpty()) {
            val activePlans = plans.filter { plan -> plan.slots.any { it.live } }
            val partitionCount = minOf(MAX_PUBLICATION_DISPATCH_PARTITIONS, activePlans.size)
            val buckets = List(partitionCount) { ArrayList<DurablePublication>() }
            activePlans.forEachIndexed { index, plan ->
                buckets[index % partitionCount].addAll(plan.slots.filter { it.live }.map { it.publication })
            }
            val prepareResults = try {
                coroutineScope {
                    buckets.map { bucket ->
                        async {
                            bucket to runCatching {
                                awaitStorageOperation {
                                    storage.preparePublicationDeliveriesBatch(bucket.map { publication ->
                                        PublicationPrepareBatchItem(publication,
                                            clientManager.collectPublicationCandidates(tree, publication), nodeId)
                                    })
                                }
                            }
                        }
                    }.awaitAll()
                }
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (_: Exception) {
                coroutineScope {
                    plans.forEach { plan ->
                        launch {
                            plan.slots.forEach { slot -> dispatchClaimedPublication(slot.publication) }
                            plan.failures.forEach { (publication, failure) ->
                                failClaimedPublication(publication, failure)
                            }
                        }
                    }
                }
                return
            }
            if (prepareResults.any { it.second.isFailure }) {
                // Fall back to per-publication isolation while preserving each publisher's FIFO order.
                coroutineScope {
                    plans.forEach { plan ->
                        launch {
                            plan.slots.forEach { slot -> dispatchClaimedPublication(slot.publication) }
                            plan.failures.forEach { (publication, failure) ->
                                failClaimedPublication(publication, failure)
                            }
                        }
                    }
                }
                return
            }
            for ((bucket, result) in prepareResults) {
                val prepared = result.getOrThrow()
                bucket.forEachIndexed { index, publication ->
                    preparedByPublication[publication.publicationId] = prepared[index]
                }
            }
        }
        for (plan in plans) {
            var failure: Exception? = null
            val kept = ArrayList<Qos2DispatchSlot>(plan.slots.size)
            for (slot in plan.slots) {
                if (failure != null) {
                    plan.failures.add(slot.publication to failure)
                    continue
                }
                if (slot.live && preparedByPublication[slot.publication.publicationId] == null) {
                    val stale = IllegalStateException("Publication delivery plan claim is stale")
                    failure = stale
                    plan.failures.add(slot.publication to stale)
                    continue
                }
                kept.add(slot)
            }
            plan.slots.clear()
            plan.slots.addAll(kept)
        }

        val pipelineAllowed = RuleFactory.ruleCount == 0 && !Application.isCluster
        if (pipelineAllowed) {
            for (plan in plans) {
                val liveSlots = plan.slots.filter { it.live }
                if (liveSlots.isEmpty()) continue
                var target: PublicationDeliveryTarget? = null
                var eligible = true
                for (slot in liveSlots) {
                    val pending = preparedByPublication[slot.publication.publicationId]
                    if (pending == null || pending.size != 1) {
                        eligible = false
                        break
                    }
                    val candidate = pending[0]
                    val selected = target
                    if (selected == null) target = candidate
                    else if (selected.clientId != candidate.clientId || selected.sessionId != candidate.sessionId) {
                        eligible = false
                        break
                    }
                    if (!clientManager.isLocalPublicationTargetReady(candidate)) {
                        eligible = false
                        break
                    }
                }
                plan.pipeline = eligible && target != null
            }
        }

        // Enqueue all pipeline-eligible groups in deterministic order before awaiting any result.
        val pendingEnqueues = LinkedHashMap<String, ArrayList<Pair<Qos2DispatchSlot, PublicationDeliveryTarget>>>()
        for (plan in plans) {
            if (!plan.pipeline) continue
            for (slot in plan.slots) {
                if (!slot.live) continue
                val target = requireNotNull(preparedByPublication[slot.publication.publicationId]).single()
                val key = target.clientId + "\u0000" + target.sessionId
                pendingEnqueues.getOrPut(key) { ArrayList() }.add(slot to target)
            }
        }
        for (entries in pendingEnqueues.values) {
            val futures = try {
                clientManager.tryEnqueueLocalPublicationDeliveries(entries.map { (slot, target) ->
                    slot.publication to target
                })
            } catch (failure: Exception) {
                entries.forEach { (slot, _) ->
                    slot.enqueueFailure = failure
                }
                continue
            }
            if (futures == null) {
                val failure = IllegalStateException("Publication target is no longer local")
                entries.forEach { (slot, _) ->
                    slot.enqueueFailure = failure
                }
                continue
            }
            entries.forEachIndexed { index, (slot, _) ->
                slot.future = futures[index]
            }
        }

        val completedByPlan = coroutineScope {
            plans.map { plan ->
                async { processQos2DispatchPlan(plan, preparedByPublication) }
            }.awaitAll()
        }

        val completedCandidates = completedByPlan.flatten()
        if (completedCandidates.isNotEmpty()) {
            val activeCompleted = completedByPlan.filter { it.isNotEmpty() }
            val partitionCount = minOf(MAX_PUBLICATION_DISPATCH_PARTITIONS, activeCompleted.size)
            val buckets = List(partitionCount) { ArrayList<Pair<DurablePublication, Boolean>>() }
            activeCompleted.forEachIndexed { index, completed ->
                buckets[index % partitionCount].addAll(completed)
            }
            coroutineScope {
                buckets.filter { it.isNotEmpty() }.forEach { bucket ->
                    launch { completeBatchAndRecordMetrics(bucket) }
                }
            }
        }
    }

    private suspend fun processQos2DispatchPlan(
        plan: Qos2DispatchPlan,
        preparedByPublication: Map<String, List<PublicationDeliveryTarget>?>
    ): List<Pair<DurablePublication, Boolean>> {
        if (plan.failures.isNotEmpty()) {
            coroutineScope {
                plan.failures.forEach { (publication, failure) ->
                    launch { failClaimedPublication(publication, failure) }
                }
            }
        }
        val completed = ArrayList<Pair<DurablePublication, Boolean>>(plan.slots.size)
        var groupFailure: Exception? = null
        if (plan.pipeline) {
            for (slot in plan.slots) {
                val publication = slot.publication
                if (groupFailure != null) {
                    failClaimedPublication(publication, groupFailure)
                    continue
                }
                if (!slot.live) {
                    completed.add(publication to false)
                    continue
                }
                val enqueueFailure = slot.enqueueFailure
                if (enqueueFailure != null) {
                    failClaimedPublication(publication, enqueueFailure)
                    groupFailure = enqueueFailure
                    continue
                }
                val future = slot.future
                if (future == null) {
                    val failure = IllegalStateException("Publication delivery was not enqueued")
                    failClaimedPublication(publication, failure)
                    groupFailure = failure
                    continue
                }
                try {
                    val result = future.coAwait()
                    check(result != PublicationDeliveryResult.RETRY && result != PublicationDeliveryResult.STALE) {
                        "Publication target ${slot.publication.sourceOwner.clientId} was not accepted: $result"
                    }
                    completed.add(publication to !publication.isExpired())
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (failure: Exception) {
                    failClaimedPublication(publication, failure)
                    groupFailure = failure
                }
            }
        } else {
            for (slot in plan.slots) {
                val publication = slot.publication
                if (groupFailure != null) {
                    failClaimedPublication(publication, groupFailure)
                    continue
                }
                if (!slot.live) {
                    completed.add(publication to false)
                    continue
                }
                val pending = requireNotNull(preparedByPublication[publication.publicationId])
                try {
                    val remainingLease = publication.leaseUntilMillis - System.currentTimeMillis()
                    check(remainingLease > 0) { "Publication lease has expired before dispatch" }
                    val published = checkNotNull(withTimeoutOrNull(minOf(remainingLease, PUBLICATION_DISPATCH_TIMEOUT_MILLIS)) {
                        deliverPreparedQos2Publication(publication, pending)
                    }) { "Publication acceptance timed out" }
                    completed.add(publication to published)
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (failure: Exception) {
                    failClaimedPublication(publication, failure)
                    groupFailure = failure
                }
            }
        }
        return completed
    }

    private suspend fun dispatchQos2GroupsSequentially(publications: List<DurablePublication>) {
        val grouped = LinkedHashMap<String, ArrayList<DurablePublication>>()
        for (publication in publications) {
            grouped.getOrPut(publication.sourceOwner.clientId) { ArrayList() }.add(publication)
        }
        coroutineScope {
            grouped.values.forEach { group ->
                launch {
                    group.forEach { publication -> dispatchClaimedPublication(publication) }
                }
            }
        }
    }

    private suspend fun deliverPreparedQos2Publication(
        publication: DurablePublication,
        pending: List<com.wind.taiyi.storage.PublicationDeliveryTarget>
    ): Boolean {
        clientManager.deliverPreparedPublicationTargets(publication, pending, storageManager.ownedSessionStorage, nodeId)
        if (RuleFactory.ruleCount == 0 && !Application.isCluster) return !publication.isExpired()
        var message = publication.currentMessage() ?: return false
        if (RuleFactory.ruleCount > 0) {
            val event = JsonObject().put("eventType", "message.publish")
                .put("clientid", publication.sourceOwner.clientId).put("topic", message.topicName())
                .put("qos", message.qosLevel().value()).put("retain", message.isRetain)
                .put("payload", message.payload().bytes).put("node", nodeId)
                .put("timestamp", publication.firstPublishedAtMillis).put("publicationId", publication.publicationId)
            vertx.eventBus().request<String>(EventBusAddress.RULE_ENGINE_EVENT, event,
                DeliveryOptions().setLocalOnly(true).setSendTimeout(PUBLICATION_EVENTBUS_TIMEOUT_MILLIS)).coAwait()
            message = publication.currentMessage() ?: return false
        }
        if (!Application.isCluster) return true
        val wireMessage = MqttPublishMessageImpl(message.messageId(), message.qosLevel(), message.isDup(),
            message.isRetain(), message.topicName(), message.payload(), message.properties())
        val envelope = TransmissiblePublishMessage(
            clientId = publication.sourceOwner.clientId,
            nodeId = nodeId,
            actualTopic = message.topicName(),
            timestamp = System.currentTimeMillis(),
            message = wireMessage,
            sequence = TransmissiblePublishMessage.nextSequence(),
            publicationId = publication.publicationId,
            durablePublication = publication
        )
        val response = vertx.eventBus().request<JsonObject>(
            EventBusAddress.distributeMessageAddr("local"), envelope,
            DeliveryOptions().setLocalOnly(true).setSendTimeout(PUBLICATION_EVENTBUS_TIMEOUT_MILLIS)
        ).coAwait()
        check(EventBusResponse.fromJsonObject(response.body()).success) {
            "Remote publication dispatch was rejected: ${response.body()}"
        }
        return true
    }

    private suspend fun completeBatchAndRecordMetrics(candidates: List<Pair<DurablePublication, Boolean>>) {
        val storage = storageManager.ownedSessionStorage
        val pubs = candidates.map { it.first }
        val results = try {
            awaitStorageOperation {
                if (pubs.size == 1) listOf(storage.completePublication(pubs[0], System.currentTimeMillis()))
                else storage.completePublicationBatch(pubs, System.currentTimeMillis())
            }
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (_: Exception) {
            // Fall back to individual completion if batch commit fails.
            coroutineScope {
                candidates.forEach { (publication, published) ->
                    launch {
                        try {
                            awaitStorageOperation {
                                check(storage.completePublication(publication, System.currentTimeMillis())) {
                                    "Publication acknowledgement was stale"
                                }
                            }
                            if (published && publication.source is PublicationSource.Qos2) {
                                Application.metricsCollector?.incrementMessagesPublished()
                            }
                        } catch (cancelled: CancellationException) {
                            throw cancelled
                        } catch (failure: Exception) {
                            failClaimedPublication(publication, failure)
                        }
                    }
                }
            }
            return
        }
        for (i in candidates.indices) {
            val (publication, published) = candidates[i]
            if (results[i]) {
                if (published && publication.source is PublicationSource.Qos2) {
                    Application.metricsCollector?.incrementMessagesPublished()
                }
            } else {
                failClaimedPublication(publication, IllegalStateException("Publication acknowledgement was stale"))
            }
        }
    }

    private suspend fun failClaimedPublication(publication: DurablePublication, failure: Exception) {
        val storage = storageManager.ownedSessionStorage
        val failedAt = System.currentTimeMillis()
        val backoff = minOf(PUBLICATION_MAX_RETRY_DELAY_MILLIS,
            PUBLICATION_INITIAL_RETRY_DELAY_MILLIS * (1L shl (publication.attempt - 1).coerceIn(0, 8)))
        val retryScheduled = runCatching {
            awaitStorageOperation {
                storage.failPublication(publication, Math.addExact(failedAt, backoff), failedAt)
            }
        }.onFailure {
            if (it is CancellationException) throw it
            failure.addSuppressed(it)
        }.getOrDefault(false)
        logger.warn("Durable publication {} failed on attempt {}; retry state updated: {}",
            publication.publicationId, publication.attempt, retryScheduled, failure)
    }

    private suspend fun dispatchClaimedPublication(publication: DurablePublication) {
        val storage = storageManager.ownedSessionStorage
        try {
            val remainingLease = publication.leaseUntilMillis - System.currentTimeMillis()
            check(remainingLease > 0) { "Publication lease has expired before dispatch" }
            val published = checkNotNull(withTimeoutOrNull(minOf(remainingLease, PUBLICATION_DISPATCH_TIMEOUT_MILLIS)) {
                dispatchPublication(publication)
            }) { "Publication acceptance timed out" }
            awaitStorageOperation {
                check(storage.completePublication(publication,
                    System.currentTimeMillis())) { "Publication acknowledgement was stale" }
            }
            if (published && publication.source is PublicationSource.Qos2) {
                Application.metricsCollector?.incrementMessagesPublished()
            }
        } catch (failure: CancellationException) {
            throw failure
        } catch (failure: Exception) {
            failClaimedPublication(publication, failure)
        }
    }

    private suspend fun dispatchPublication(publication: DurablePublication): Boolean {
        if (publication.publication.isRetain) {
            awaitStorageOperation {
                check(storageManager.ownedSessionStorage.applyRetainedPublication(publication)) {
                    "Retained publication claim was stale"
                }
            }
        }
        var message = publication.currentMessage() ?: return false
        if (publication.extensions.handlers.isNotEmpty()) {
            Application.handlerRegistry.executeDurablePublishHandlers(DurablePublishContext(
                publication.publicationId, publication.sourceOwner.clientId,
                JsonPublishMessage.from(message), publication.extensions))
        }
        message = publication.currentMessage() ?: return false
        val tree = subscriptionTreeManagerOverride ?: runCatching { Application.subTreeManager }
            .getOrElse { error("Subscription tree is not initialized for durable publication dispatch") }
        clientManager.acceptPublicationLocally(tree, publication, storageManager.ownedSessionStorage, nodeId)
        message = publication.currentMessage() ?: return false
        if (RuleFactory.ruleCount > 0) {
            val event = JsonObject().put("eventType", "message.publish")
                .put("clientid", publication.sourceOwner.clientId).put("topic", message.topicName())
                .put("qos", message.qosLevel().value()).put("retain", message.isRetain)
                .put("payload", message.payload().bytes).put("node", nodeId)
                .put("timestamp", publication.firstPublishedAtMillis).put("publicationId", publication.publicationId)
            vertx.eventBus().request<String>(EventBusAddress.RULE_ENGINE_EVENT, event,
                DeliveryOptions().setLocalOnly(true).setSendTimeout(PUBLICATION_EVENTBUS_TIMEOUT_MILLIS)).coAwait()
            message = publication.currentMessage() ?: return false
        }
        if (!Application.isCluster) return true
        val wireMessage = MqttPublishMessageImpl(message.messageId(), message.qosLevel(), message.isDup(),
            message.isRetain(), message.topicName(), message.payload(), message.properties())
        val envelope = TransmissiblePublishMessage(
            clientId = publication.sourceOwner.clientId,
            nodeId = nodeId,
            actualTopic = message.topicName(),
            timestamp = System.currentTimeMillis(),
            message = wireMessage,
            sequence = TransmissiblePublishMessage.nextSequence(),
            publicationId = publication.publicationId,
            durablePublication = publication
        )
        val response = vertx.eventBus().request<JsonObject>(
            EventBusAddress.distributeMessageAddr("local"), envelope,
            DeliveryOptions().setLocalOnly(true).setSendTimeout(PUBLICATION_EVENTBUS_TIMEOUT_MILLIS)
        ).coAwait()
        check(EventBusResponse.fromJsonObject(response.body()).success) {
            "Remote publication dispatch was rejected: ${response.body()}"
        }
        return true
    }

    private fun shouldRetryMessage(message: InflightMessage, currentTime: Long): Boolean =
        currentTime - message.lastSendAt > TimeConstant.INFLIGHT_MESSAGE_TIMEOUT && message.status == InflightStatus.PENDING

    private companion object {
        const val MAX_MAINTENANCE_HEADERS = 64
        const val MAX_MAINTENANCE_CLEANUP_ENTRIES = 32
        const val MAX_MAINTENANCE_CHILD_RECORDS = 128
        const val MAX_RETAINED_SCAN_RECORDS = 64
        const val MAX_PUBLICATIONS_PER_ROUND = 600
        const val MAX_PUBLICATIONS_PER_PUBLISHER = 64
        const val MAX_PUBLICATION_SCAN_RECORDS = 40
        const val MAX_PUBLICATION_DISPATCH_PARTITIONS = 8
        const val PUBLICATION_LEASE_MILLIS = 30_000L
        const val PUBLICATION_DISPATCH_TIMEOUT_MILLIS = 20_000L
        const val PUBLICATION_INITIAL_RETRY_DELAY_MILLIS = 1_000L
        const val PUBLICATION_MAX_RETRY_DELAY_MILLIS = 60_000L
        const val PUBLICATION_EVENTBUS_TIMEOUT_MILLIS = 5_000L
    }
}

private data class MaintenanceStats(
    var totalProcessed: Int = 0,
    var expiredMessageCount: Int = 0,
    var retryCount: Int = 0
)

private class Qos2DispatchSlot(val publication: DurablePublication, val live: Boolean) {
    var future: Future<PublicationDeliveryResult>? = null
    var enqueueFailure: Exception? = null
}

private class Qos2DispatchPlan(val clientId: String) {
    val slots = ArrayList<Qos2DispatchSlot>()
    val failures = ArrayList<Pair<DurablePublication, Exception>>()
    var pipeline: Boolean = false
}
