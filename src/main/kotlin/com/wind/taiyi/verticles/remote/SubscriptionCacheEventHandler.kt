package com.wind.taiyi.verticles.remote

import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.storage.SessionRoutingHeader
import com.wind.taiyi.storage.ignite.CacheEventHandler
import javax.cache.event.CacheEntryEvent

/** Both header and child changes invalidate the current client view, including disconnects. */
class SubscriptionCacheEventHandler(private val reconcile: (String) -> Unit) : CacheEventHandler {
    constructor(tree: ClusterTreeManager) : this(tree::reconcileClient)

    private fun invalidate(event: CacheEntryEvent<out Any, out Any>) {
        val currentHeader = event.value as? SessionRoutingHeader
        val previousHeader = event.oldValue as? SessionRoutingHeader
        if (currentHeader != null || previousHeader != null) {
            if (currentHeader?.owner == previousHeader?.owner && currentHeader?.online == previousHeader?.online &&
                currentHeader?.persistentSubscriptions == previousHeader?.persistentSubscriptions) return
            (event.key as? String)?.let(reconcile)
            return
        }
        val clientId = (event.value as? SubscriptionRecord)?.clientId
            ?: (event.oldValue as? SubscriptionRecord)?.clientId
            ?: return
        reconcile(clientId)
    }

    override fun handleCreated(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = invalidate(event)
    override fun handleUpdated(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = invalidate(event)
    override fun handleRemoved(cacheName: String, event: CacheEntryEvent<out Any, out Any>) = invalidate(event)
}
