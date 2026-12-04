package org.aether.common.result

/**
 * Result type for error handling without exceptions
 * Used throughout the codebase for fallible operations
 */
@kotlinx.serialization.Serializable
sealed interface Result<out T> {
    @kotlinx.serialization.Serializable
    data class Success<out T>(val value: T) : Result<T>

    @kotlinx.serialization.Serializable
    data class Failure(val error: Error) : Result<Nothing>

    @kotlinx.serialization.Serializable
    sealed class Error(
        val code: String,
        val message: String,
        val cause: String? = null,
        val recoverable: Boolean = true
    ) {
        @kotlinx.serialization.Serializable
        data class Io(
            override val message: String,
            override val cause: String? = null,
            override val recoverable: Boolean = true
        ) : Error("IO_ERROR", message, cause, recoverable)

        @kotlinx.serialization.Serializable
        data class Parse(
            override val message: String,
            override val cause: String? = null
        ) : Error("PARSE_ERROR", message, cause, false)

        @kotlinx.serialization.Serializable
        data class Validation(
            override val message: String,
            val field: String? = null,
            override val cause: String? = null
        ) : Error("VALIDATION_ERROR", message, cause, false)

        @kotlinx.serialization.Serializable
        data class NotFound(
            override val message: String,
            val resourceId: String? = null
        ) : Error("NOT_FOUND", message, null, false)

        @kotlinx.serialization.Serializable
        data class Unauthorized(
            override val message: String,
            override val cause: String? = null
        ) : Error("UNAUTHORIZED", message, cause, false)

        @kotlinx.serialization.Serializable
        data class QuotaExceeded(
            override val message: String,
            val retryAfter: Long? = null,  // Seconds
            override val cause: String? = null
        ) : Error("QUOTA_EXCEEDED", message, cause, true)

        @kotlinx.serialization.Serializable
        data class LicenseViolation(
            override val message: String,
            val sourceId: String,
            override val cause: String? = null
        ) : Error("LICENSE_VIOLATION", message, cause, false)

        @kotlinx.serialization.Serializable
        data class PrivacyViolation(
            override val message: String,
            val privacyClass: String,
            override val cause: String? = null
        ) : Error("PRIVACY_VIOLATION", message, cause, false)

        @kotlinx.serialization.Serializable
        data class DenylistViolation(
            override val message: String,
            val dependency: String
        ) : Error("DENYLIST_VIOLATION", message, null, false)

        @kotlinx.serialization.Serializable
        data class Internal(
            override val message: String,
            override val cause: String? = null
        ) : Error("INTERNAL_ERROR", message, cause, false)

        @kotlinx.serialization.Serializable
        data class Timeout(
            override val message: String,
            val operation: String,
            override val cause: String? = null
        ) : Error("TIMEOUT", message, cause, true)

        @kotlinx.serialization.Serializable
        data class CircuitOpen(
            override val message: String,
            val sourceId: String,
            override val cause: String? = null
        ) : Error("CIRCUIT_OPEN", message, cause, true)

        @kotlinx.serialization.Serializable
        data class StaleData(
            override val message: String,
            val age: Long,  // Milliseconds
            val maxAge: Long
        ) : Error("STALE_DATA", message, null, true)
    }

    companion object {
        fun <T> success(value: T): Result<T> = Success(value)
        fun <T> failure(error: Error): Result<T> = Failure(error)
        fun <T> failure(code: String, message: String, cause: String? = null, recoverable: Boolean = true): Result<T> =
            Failure(Error.Internal(message, cause))
    }

    fun isSuccess(): Boolean = this is Success
    fun isFailure(): Boolean = this is Failure

    fun getOrNull(): T? = when (this) {
        is Success -> value
        is Failure -> null
    }

    fun getOrElse(default: T): T = when (this) {
        is Success -> value
        is Failure -> default
    }

    fun getOrThrow(): T = when (this) {
        is Success -> value
        is Failure -> throw ResultException(error)
    }

    fun <R> map(transform: (T) -> R): Result<R> = when (this) {
        is Success -> Success(transform(value))
        is Failure -> this
    }

    fun <R> flatMap(transform: (T) -> Result<R>): Result<R> = when (this) {
        is Success -> transform(value)
        is Failure -> this
    }

    fun onSuccess(action: (T) -> Unit): Result<T> = when (this) {
        is Success -> { action(value); this }
        is Failure -> this
    }

    fun onFailure(action: (Error) -> Unit): Result<T> = when (this) {
        is Success -> this
        is Failure -> { action(error); this }
    }

    fun fold<R>(onSuccess: (T) -> R, onFailure: (Error) -> R): R = when (this) {
        is Success -> onSuccess(value)
        is Failure -> onFailure(error)
    }
}

class ResultException(val error: Result.Error) : RuntimeException(error.message, error.cause?.let { RuntimeException(it) })