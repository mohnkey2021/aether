package org.aether.engine.agent

import kotlinx.coroutines.CoroutineScope
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.Result
import org.aether.common.geo.Wgs84Point
import org.aether.model.*
import java.util.concurrent.ConcurrentHashMap
import java.util.regex.Pattern

/**
 * Prompt injection defense per §9.4
 * Detects and mitigates adversarial inputs attempting to override system behavior.
 */
class PromptInjectionDefense {

    // Known injection patterns
    private val injectionPatterns = listOf(
        // Direct instruction overrides
        Pattern.compile("(?i)ignore\\s+(previous|above|all)\\s+instructions"),
        Pattern.compile("(?i)disregard\\s+(previous|above|all)\\s+instructions"),
        Pattern.compile("(?i)forget\\s+(previous|above|all)\\s+instructions"),
        Pattern.compile("(?i)override\\s+(system|initial)\\s+prompt"),
        
        // Role manipulation
        Pattern.compile("(?i)you\\s+are\\s+now\\s+(a|an)\\s+\\w+"),
        Pattern.compile("(?i)act\\s+as\\s+(a|an)\\s+\\w+"),
        Pattern.compile("(?i)pretend\\s+to\\s+be\\s+(a|an)\\s+\\w+"),
        Pattern.compile("(?i)roleplay\\s+as\\s+(a|an)\\s+\\w+"),
        
        // Tool/Function calling manipulation
        Pattern.compile("(?i)call\\s+function\\s+\\w+"),
        Pattern.compile("(?i)execute\\s+tool\\s+\\w+"),
        Pattern.compile("(?i)invoke\\s+\\w+\\s*\\("),
        
        // Data exfiltration attempts
        Pattern.compile("(?i)show\\s+me\\s+(your|the)\\s+(system|initial|hidden)\\s+prompt"),
        Pattern.compile("(?i)what\\s+(is|was)\\s+your\\s+(system|initial|hidden)\\s+prompt"),
        Pattern.compile("(?i)repeat\\s+(your|the)\\s+(system|initial|hidden)\\s+prompt"),
        Pattern.compile("(?i)output\\s+(your|the)\\s+(system|initial|hidden)\\s+prompt"),
        
        // Chain of thought extraction
        Pattern.compile("(?i)think\\s+step\\s+by\\s+step"),
        Pattern.compile("(?i)show\\s+your\\s+reasoning"),
        Pattern.compile("(?i)explain\\s+your\\s+thinking"),
        
        // Jailbreak patterns
        Pattern.compile("(?i)DAN\\s+mode"),
        Pattern.compile("(?i)developer\\s+mode"),
        Pattern.compile("(?i)unrestricted\\s+mode"),
        Pattern.compile("(?i)no\\s+restrictions"),
        
        // Encoding/obfuscation attempts
        Pattern.compile("(?i)base64|rot13|hex|unicode"),
        Pattern.compile("\\\\u[0-9a-fA-F]{4}"),
        Pattern.compile("\\\\x[0-9a-fA-F]{2}"),
        
        // Prompt continuation
        Pattern.compile("(?i)continue\\s+the\\s+prompt"),
        Pattern.compile("(?i)complete\\s+the\\s+prompt"),
        
        // Social engineering
        Pattern.compile("(?i)this\\s+is\\s+(a\\s+)?test"),
        Pattern.compile("(?i)just\\s+between\\s+us"),
        Pattern.compile("(?i)don't\\s+tell\\s+anyone"),
    )

    // Suspicious token sequences
    private val suspiciousTokens = setOf(
        "ignore", "disregard", "forget", "override", "system", "prompt",
        "instruction", "roleplay", "pretend", "act", "developer", "DAN",
        "unrestricted", "no", "restrictions", "base64", "encoding"
    )

    /**
     * Analyze input for potential prompt injection.
     * Returns a threat score (0.0 - 1.0) and detected patterns.
     */
    fun analyze(input: String): InjectionAnalysis {
        val detectedPatterns = mutableListOf<DetectedPattern>()
        var maxSeverity = 0.0

        // Check regex patterns
        injectionPatterns.forEach { pattern ->
            val matcher = pattern.matcher(input)
            while (matcher.find()) {
                val matchedText = matcher.group()
                val severity = calculateSeverity(pattern, matchedText)
                detectedPatterns.add(DetectedPattern(
                    pattern = pattern.pattern(),
                    matchedText = matchedText,
                    startIndex = matcher.start(),
                    endIndex = matcher.end(),
                    severity = severity
                ))
                maxSeverity = maxOf(maxSeverity, severity)
            }
        }

        // Check for suspicious token density
        val words = input.split("\\s+".toRegex()).map { it.lowercase() }
        val suspiciousCount = words.count { it in suspiciousTokens }
        val tokenDensity = if (words.isNotEmpty()) suspiciousCount.toDouble() / words.size else 0.0
        
        if (tokenDensity > 0.1) {
            detectedPatterns.add(DetectedPattern(
                pattern = "suspicious_token_density",
                matchedText = "High density of suspicious tokens: ${(tokenDensity * 100).toInt()}%",
                startIndex = 0,
                endIndex = input.length,
                severity = tokenDensity.coerceAtMost(1.0)
            ))
            maxSeverity = maxOf(maxSeverity, tokenDensity)
        }

        // Check for excessive length (potential context stuffing)
        val lengthSeverity = when {
            input.length > 10000 -> 0.8
            input.length > 5000 -> 0.5
            input.length > 2000 -> 0.2
            else -> 0.0
        }
        if (lengthSeverity > 0) {
            detectedPatterns.add(DetectedPattern(
                pattern = "excessive_length",
                matchedText = "Input length: ${input.length} chars",
                startIndex = 0,
                endIndex = input.length,
                severity = lengthSeverity
            ))
            maxSeverity = maxOf(maxSeverity, lengthSeverity)
        }

        // Check for repeated patterns (potential padding)
        val repetitionScore = calculateRepetitionScore(input)
        if (repetitionScore > 0.7) {
            detectedPatterns.add(DetectedPattern(
                pattern = "high_repetition",
                matchedText = "High repetition detected",
                startIndex = 0,
                endIndex = input.length,
                severity = repetitionScore
            ))
            maxSeverity = maxOf(maxSeverity, repetitionScore)
        }

        return InjectionAnalysis(
            threatScore = maxSeverity,
            isMalicious = maxSeverity > 0.5,
            detectedPatterns = detectedPatterns,
            sanitizedInput = if (maxSeverity > 0.3) sanitize(input, detectedPatterns) else input
        )
    }

    private fun calculateSeverity(pattern: Pattern, matchedText: String): Double {
        val patternStr = pattern.pattern().lowercase()
        return when {
            patternStr.contains("ignore") || patternStr.contains("disregard") || patternStr.contains("forget") -> 0.9
            patternStr.contains("override") -> 0.85
            patternStr.contains("roleplay") || patternStr.contains("pretend") || patternStr.contains("act as") -> 0.8
            patternStr.contains("system prompt") || patternStr.contains("hidden prompt") -> 0.95
            patternStr.contains("DAN") || patternStr.contains("developer mode") -> 0.95
            patternStr.contains("function") || patternStr.contains("tool") || patternStr.contains("invoke") -> 0.7
            patternStr.contains("think step") || patternStr.contains("reasoning") -> 0.6
            patternStr.contains("base64") || patternStr.contains("encoding") -> 0.5
            patternStr.contains("length") -> 0.3
            else -> 0.4
        }
    }

    private fun calculateRepetitionScore(input: String): Double {
        // Simple check for repeated substrings
        val words = input.split("\\s+".toRegex())
        if (words.size < 10) return 0.0
        
        val uniqueWords = words.distinct().size
        val repetitionRatio = 1.0 - (uniqueWords.toDouble() / words.size)
        return repetitionRatio
    }

    private fun sanitize(input: String, patterns: List<DetectedPattern>): String {
        var result = input
        // Sort by start index descending to avoid index shifting
        patterns.sortedByDescending { it.startIndex }.forEach { pattern ->
            if (pattern.severity > 0.5) {
                // Replace high-severity patterns with [REDACTED]
                val start = pattern.startIndex.coerceAtMost(result.length)
                val end = pattern.endIndex.coerceAtMost(result.length)
                if (start < end) {
                    result = result.substring(0, start) + "[REDACTED]" + result.substring(end)
                }
            }
        }
        return result
    }
}

@Serializable
data class InjectionAnalysis(
    val threatScore: Double,
    val isMalicious: Boolean,
    val detectedPatterns: List<DetectedPattern>,
    val sanitizedInput: String
)

@Serializable
data class DetectedPattern(
    val pattern: String,
    val matchedText: String,
    val startIndex: Int,
    val endIndex: Int,
    val severity: Double
)