package com.wind.taiyi.storage

/**
 * User login authentication record data class
 * Stores core information required for user authentication
 */
data class LoginAuthRecord(
  val username: String,
  val password: String,
  val isActive: Boolean = true,
  var createdAt: Long = System.currentTimeMillis(),
  val lastLoginAt: Long? = null,
  val id: String? = null,
  // Missing on legacy binary records; absence never grants management privileges.
  val roles: Set<String>? = null
)

/**
 * Login authentication storage interface
 * Defines CRUD operation specifications for user authentication information
 */
interface LoginAuthStorage {

    /**
     * Save or update user authentication record
     * Updates information if user already exists, creates new record if not exists
     * @param user User authentication record to be saved
     */
    fun saveUser(user: LoginAuthRecord)

    /**
     * Atomically create the initial user only when no user records exist, including inactive users.
     * Serializes with ordinary saves across nodes. False means the store was already initialized;
     * storage failures and bounded lock-wait timeouts propagate to the caller.
     */
    fun createBootstrapUserIfEmpty(user: LoginAuthRecord): Boolean

    /** Create a configured user only if its username is absent, including inactive records.
     * Uses a stable identity and shares the ordinary-save/bootstrap creation lock across nodes.
     * False preserves the existing record; storage and unknown-commit failures propagate.
     */
    fun createConfiguredUserIfAbsent(user: LoginAuthRecord): Boolean

    /**
     * Query authentication information of active users by username
     * @param username Username
     * @return Matching user authentication record, returns null if user does not exist or is deactivated
     */
    fun getUser(username: String): LoginAuthRecord?

    /** Read the current active record by its authoritative cache identity. */
    fun getUserById(id: String): LoginAuthRecord?

    /**
     * Update roles only while the same identified user remains active. Preserve the
     * current password and metadata; native failures and unknown commit outcomes propagate.
     */
    fun updateRoles(expected: LoginAuthRecord, roles: Set<String>): Boolean

    /**
     * Update user's last login time to current time
     * @param username Username
     */
    fun updateLastLogin(username: String)

    /**
     * Update user's password
     * @param username Username
     * @param newPassword New password
     */
    fun updatePassword(username: String, newPassword: String)

    /**
     * Replace the password only while the identified record remains active and its
     * username and password still match the authenticated snapshot. Preserve current
     * metadata; missing identity, changed credentials or inactive users return false.
     * Native storage failures propagate, including an unknown commit outcome.
     */
    fun replacePasswordIfUnchanged(expected: LoginAuthRecord, newPasswordHash: String): Boolean

    /**
     * Deactivate specified user (set isActive to false)
     * @param username Username
     */
    fun deactivateUser(username: String)

    /**
     * Get all user authentication records, including inactive users
     * Query, materialization and record conversion failures propagate to the caller.
     * @return List of all user authentication records; empty only after a successful read with no users
     */
    fun getAllUsers(): List<LoginAuthRecord>
}
