package com.wind.taiyi.storage

import com.wind.taiyi.storage.ignite.CacheEventHandler

/**
 * Storage manager top-level interface
 * Unifies management of all business storage abstract capabilities, depends on storage interfaces rather than concrete implementations, ensuring extensibility
 */
interface StorageManager {
    val ownedSessionStorage: OwnedSessionStorage
    val nodeBootId: java.util.UUID

    /**
     * Client storage
     */
    val clientStorage: ClientStorage

    /**
     * Session storage
     */
    val sessionStorage: SessionStorage

    /**
     * Subscription relationship storage
     */
    val subscriptionStorage: SubscriptionStorage

    /**
     * Retained message storage
     */
    val retainedMessageStorage: RetainedMessageStorage

    /**
     * In-flight message storage
     */
    val inflightMessageStorage: InflightMessageStorage

    /**
     * Login authentication storage
     */
    val loginAuthStorage: LoginAuthStorage

    /**
     * Publish ACL storage
     */
    val publishAclStorage: PublishAclStorage

    /**
     * Subscribe ACL storage
     */
    val subscribeAclStorage: SubscribeAclStorage

    /**
     * Rule storage
     */
    val ruleStorage: RuleStorage

    /**
     * Action config storage
     */
    val actionConfigStorage: ActionConfigStorage

    /**
     * Connector config storage
     */
    val connectorConfigStorage: ConnectorConfigStorage

    /** Check storage availability without changing business data; run on an owned worker. */
    fun checkReadiness()

    /**
     * Register asynchronous continuous query listening for specified cache
     */
    fun registerAsyncListener(cacheName: String, eventHandler: CacheEventHandler): AutoCloseable

    /** Stop new cache callbacks and wait for callbacks already executing, without closing storage. */
    fun stopAsyncListeners()

    /** Number of currently active async continuous query listeners. */
    fun activeAsyncListenerCount(): Int = 0

    /** Number of currently open native continuous query cursors. */
    fun activeAsyncCursorCount(): Int = 0

    /**
     * Add database user
     */
    fun addDBUser(username: String, password: String)

    /**
     * Alter database user password
     */
    fun alterDBUser(username: String, password: String)

    /**
     * Drop database user
     */
    fun dropDBUser(username: String)

    /**
     * Shutdown storage manager
     * Release all underlying storage resources to ensure proper resource recycling
     */
    fun shutdown()

}
