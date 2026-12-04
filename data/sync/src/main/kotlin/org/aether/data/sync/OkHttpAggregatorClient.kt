package org.aether.data.sync

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.withContext
import kotlinx.datetime.Clock
import kotlinx.datetime.Instant
import kotlinx.datetime.utc
import kotlinx.serialization.Serializable
import kotlinx.serialization.decodeFromString
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import java.net.URI
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.net.ssl.SSLContext

/**
 * OkHttp-based implementation of AggregatorClient.
 */
class OkHttpAggregatorClient(
    private val baseUrl: String,
    private val config: ClientConfig
) : AggregatorClient {

    private val json = Json { ignoreUnknownKeys = true }
    private val client = buildHttpClient()
    private val wsClient = buildWebSocketClient()
    private val scope = Executors.newSingleThreadExecutor().asCoroutineDispatcher()

    override suspend fun authenticate(deviceId: String, apiKey: String): AuthResult = withContext(Dispatchers.IO) {
        val request = Request.Builder()
            .url("$baseUrl/api/v1/auth/device")
            .post(json.encodeToString(AuthRequest(deviceId, apiKey)).toRequestBody("application/json".toMediaType()))
            .build()

        client.newCall(request).execute().use { response ->
            val body = response.body?.string() ?: ""
            if (response.isSuccessful) {
                val result = json.decodeFromString<AuthResponse>(body)
                AuthResult(
                    success = true,
                    accessToken = result.accessToken,
                    refreshToken = result.refreshToken,
                    expiresAt = result.expiresAt?.let { Instant.parse(it) },
                    deviceId = result.deviceId,
                    error = null
                )
            } else {
                val error = json.decodeFromString<ErrorResponse>(body)
                AuthResult(false, null, null, null, null, error.message)
            }
        }
    }

    override suspend fun pushObservations(observations: List<Observation>, token: String): PushResult = withContext(Dispatchers.IO) {
        val batches = observations.chunked(config.batchSize)
        var totalAccepted = 0
        var totalRejected = 0
        val errors = mutableListOf<PushError>()
        var serverVersion = 0L

        for (batch in batches) {
            val request = Request.Builder()
                .url("$baseUrl/api/v1/observations/batch")
                .header("Authorization", "Bearer $token")
                .post(json.encodeToString(PushRequest(batch)).toRequestBody("application/json".toMediaType()))
                .build()

            client.newCall(request).execute().use { response ->
                val body = response.body?.string() ?: ""
                if (response.isSuccessful) {
                    val result = json.decodeFromString<PushResponse>(body)
                    totalAccepted += result.accepted
                    totalRejected += result.rejected
                    errors.addAll(result.errors.map { PushError(it.observationId, it.code, it.message) })
                    serverVersion = result.serverVersion
                } else {
                    val error = json.decodeFromString<ErrorResponse>(body)
                    batch.forEach { obs ->
                        errors.add(PushError(obs.observationId, "HTTP_${response.code}", error.message))
                    }
                    totalRejected += batch.size
                }
            }
        }

        PushResult(totalAccepted, totalRejected, errors, serverVersion)
    }

    override suspend fun pullWorldState(sinceVersion: Long, token: String): WorldStateDelta = withContext(Dispatchers.IO) {
        val url = "$baseUrl/api/v1/worldstate/delta?since=$sinceVersion&limit=${config.deltaLimit}"
        val request = Request.Builder()
            .url(url)
            .header("Authorization", "Bearer $token")
            .get()
            .build()

        client.newCall(request).execute().use { response ->
            val body = response.body?.string() ?: ""
            if (response.isSuccessful) {
                json.decodeFromString<WorldStateDelta>(body)
            } else {
                val error = json.decodeFromString<ErrorResponse>(body)
                throw SyncException("Failed to pull world state: ${error.message}")
            }
        }
    }

    override fun streamUpdates(token: String): Flow<WorldStateUpdate> = channelFlow {
        val webSocket = connectWebSocket(token)
        val messageChannel = kotlinx.coroutines.channels.Channel<String>(1000)

        val listener = object : WebSocketListener() {
            override fun onMessage(webSocket: WebSocket, text: String) {
                messageChannel.trySend(text)
            }

            override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                messageChannel.trySend(bytes.decodeString())
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: okhttp3.Response?) {
                messageChannel.close(t)
            }

            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                webSocket.close(1000, null)
                messageChannel.close()
            }
        }

        webSocket.initListener(listener)

        try {
            for (message in messageChannel) {
                val update = json.decodeFromString<WorldStateUpdate>(message)
                trySend(update)
            }
        } finally {
            webSocket.close(1000, "Client closing")
        }
    }.flowOn(scope)

    override suspend fun registerDevice(device: DeviceRegistration, token: String): RegistrationResult = withContext(Dispatchers.IO) {
        val request = Request.Builder()
            .url("$baseUrl/api/v1/devices/register")
            .header("Authorization", "Bearer $token")
            .post(json.encodeToString(device).toRequestBody("application/json".toMediaType()))
            .build()

        client.newCall(request).execute().use { response ->
            val body = response.body?.string() ?: ""
            if (response.isSuccessful) {
                json.decodeFromString<RegistrationResult>(body)
            } else {
                val error = json.decodeFromString<ErrorResponse>(body)
                RegistrationResult(false, null, emptyList(), 0, error.message)
            }
        }
    }

    override suspend fun downloadOfflinePack(request: OfflinePackRequest, token: String): OfflinePack = withContext(Dispatchers.IO) {
        val url = "$baseUrl/api/v1/offline/pack"
        val httpRequest = Request.Builder()
            .url(url)
            .header("Authorization", "Bearer $token")
            .post(json.encodeToString(request).toRequestBody("application/json".toMediaType()))
            .build()

        client.newCall(httpRequest).execute().use { response ->
            if (!response.isSuccessful) {
                val body = response.body?.string() ?: ""
                val error = json.decodeFromString<ErrorResponse>(body)
                throw SyncException("Failed to download offline pack: ${error.message}")
            }

            val body = response.body?.bytes() ?: throw SyncException("Empty response")
            // Response is multipart: metadata JSON + compressed data
            // For simplicity, assume JSON response with base64 data
            val responseStr = String(body)
            json.decodeFromString<OfflinePack>(responseStr)
        }
    }

    override suspend fun uploadLocalChanges(changes: List<LocalChange>, token: String): UploadResult = withContext(Dispatchers.IO) {
        val request = Request.Builder()
            .url("$baseUrl/api/v1/changes/upload")
            .header("Authorization", "Bearer $token")
            .post(json.encodeToString(UploadRequest(changes)).toRequestBody("application/json".toMediaType()))
            .build()

        client.newCall(request).execute().use { response ->
            val body = response.body?.string() ?: ""
            if (response.isSuccessful) {
                json.decodeFromString<UploadResult>(body)
            } else {
                val error = json.decodeFromString<ErrorResponse>(body)
                UploadResult(0, changes.size, changes.map { UploadError(it.toString(), "HTTP_${response.code}", error.message) }, 0)
            }
        }
    }

    override suspend fun healthCheck(): AggregatorHealth = withContext(Dispatchers.IO) {
        val request = Request.Builder()
            .url("$baseUrl/api/v1/health")
            .get()
            .build()

        client.newCall(request).execute().use { response ->
            val body = response.body?.string() ?: ""
            if (response.isSuccessful) {
                json.decodeFromString<AggregatorHealth>(body)
            } else {
                AggregatorHealth(
                    status = HealthStatus.DOWN,
                    version = "unknown",
                    uptimeSeconds = 0,
                    connectedDevices = 0,
                    observationsPerSecond = 0.0,
                    worldStateVersion = 0,
                    regions = emptyList(),
                    maintenanceWindow = null
                )
            }
        }
    }

    private fun buildHttpClient(): OkHttpClient {
        return OkHttpClient.Builder()
            .connectTimeout(config.connectTimeout)
            .readTimeout(config.readTimeout)
            .writeTimeout(config.writeTimeout)
            .retryOnConnectionFailure(true)
            .connectionPool(okhttp3.ConnectionPool(config.maxIdleConnections, config.keepAliveDuration.toMillis(), TimeUnit.MILLISECONDS))
            .build()
    }

    private fun buildWebSocketClient(): OkHttpClient {
        return OkHttpClient.Builder()
            .pingInterval(config.wsPingInterval)
            .build()
    }

    private fun connectWebSocket(token: String): WebSocket {
        val request = Request.Builder()
            .url("$baseUrl/api/v1/ws/updates?token=$token")
            .build()
        return wsClient.newWebSocket(request, WebSocketListener())
    }
}

// Request/Response DTOs
@Serializable
data class AuthRequest(
    val deviceId: String,
    val apiKey: String
)

@Serializable
data class AuthResponse(
    val accessToken: String,
    val refreshToken: String?,
    val expiresAt: String?,
    val deviceId: String
)

@Serializable
data class PushRequest(
    val observations: List<Observation>
)

@Serializable
data class PushResponse(
    val accepted: Int,
    val rejected: Int,
    val errors: List<PushErrorDto>,
    val serverVersion: Long
)

@Serializable
data class PushErrorDto(
    val observationId: String,
    val code: String,
    val message: String
)

@Serializable
data class ErrorResponse(
    val code: String,
    val message: String,
    val details: Map<String, String>?
)

@Serializable
data class UploadRequest(
    val changes: List<LocalChange>
)

class SyncException(message: String) : Exception(message)