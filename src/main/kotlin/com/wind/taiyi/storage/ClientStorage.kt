package com.wind.taiyi.storage

/**
 * Client record
 */
data class ClientRecord(
  val id: String,
  val isConnected: Boolean,
  var nodeId: String? = null,
  var deviceType: String = "unknown",
  var deviceModel: String = "unknown",
  var firmwareVersion: String = "unknown",
  val lastLoginAt: Long = System.currentTimeMillis(),
  var lastLeavedAt: Long? = null,
  var createdAt: Long? = null,
  @get:com.fasterxml.jackson.annotation.JsonIgnore
  val sessionOwner: SessionOwner? = null
)

/**
 * Client storage interface
 * Defines CRUD operation specifications for client information
 */
interface ClientStorage {

    /**
     * Save client information
     * @param client Client information
     * @return Save result
     */
    fun saveClient(client: ClientRecord): Boolean

    /**
     * Get client information
     * Storage failures are propagated.
     * @param clientId Client ID
     * @return Client information, or null after a successful lookup with no matching client
     */
    fun getClient(clientId: String): ClientRecord?

    /**
     * Client join
     * @param clientId Client ID
     * @return Join result
     */
    fun join(clientId: String): Boolean

    /**
     * Client leave
     * @param clientId Client ID
     * @return Leave result
     */
    fun leave(clientId: String): Boolean

    /**
     * Get all clients
     * Storage and record conversion failures are propagated.
     * @return List of all client records, empty only when the query succeeds without matching clients
     */
    fun getAllClients(): List<ClientRecord>

}
