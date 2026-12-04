package org.aether.engine.priority

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.datetime.Instant
import kotlinx.serialization.Serializable
import org.aether.common.geo.H3Index
import org.aether.common.result.Result
import org.aether.model.*
import java.util.concurrent.ConcurrentHashMap

/**
 * Priority Engine per §7 - Core differentiator
 * Scores places, assets, events, situations (NEVER individuals)
 * Pipeline: L0 Context → L1 Rules → L2 Baselines → L3 Convergence → L4 Learned → L5 Fusion/Calibration → L6 Governance
 */

// ============================================================================
// Rules DSL (§7.3) - Compiles to typed AST
// ============================================================================

@Serializable
sealed class RuleAst {
    @Serializable
    data class Rule(
        val id: String,
        val scope: Scope,
        val when: Condition,
        val and: Condition? = null,
        val tier: ScoreTier,
        val escalateTo: ScoreTier? = null,
        val escalateIf: Condition? = null,
        val explain: String,
        val cooldownMinutes: Int = 60,
        val hysteresisMinutes: Int = 15
    ) : RuleAst()

    @Serializable
    sealed class Scope {
        @Serializable
        data class Zone(val zoneId: String) : Scope()
        @Serializable
        data class Global() : Scope()
        @Serializable
        data class H3Cell(val cell: H3Index) : Scope()
    }

    @Serializable
    sealed class Condition {
        @Serializable
        data class Any(val conditions: List<Condition>) : Condition()
        @Serializable
        data class All(val conditions: List<Condition>) : Condition()
        @Serializable
        data class Signal(
            val signalId: String,           // e.g., "fire.detection", "adsb.emergency"
            val withinKm: Double? = null,
            val confidence: Float? = null,
            val sourceCount: Int? = null,
            val sourceTypes: List<String>? = null,
            val extra: Map<String, Any>? = null
        ) : Condition()
        @Serializable
        data class Context(
            val key: String,                // e.g., "wind.toward_zone"
            val operator: Operator,
            val value: Any
        ) : Condition()
    }

    @Serializable
    enum class Operator {
        EQ, NE, GT, GTE, LT, LTE, CONTAINS, WITHIN
    }
}

/**
 * Rules compiler - converts DSL to executable AST
 */
class RulesCompiler {
    companion object {
        fun compile(rule: RuleAst.Rule): CompiledRule {
            return CompiledRule(
                id = rule.id,
                scope = rule.scope,
                condition = compileCondition(rule.when),
                andCondition = rule.and?.let { compileCondition(it) },
                tier = rule.tier,
                escalateTo = rule.escalateTo,
                escalateCondition = rule.escalateIf?.let { compileCondition(it) },
                explainTemplate = rule.explain,
                cooldownMs = rule.cooldownMinutes * 60 * 1000L,
                hysteresisMs = rule.hysteresisMinutes * 60 * 1000L
            )
        }

        private fun compileCondition(condition: RuleAst.Condition): CompiledCondition {
            return when (condition) {
                is RuleAst.Condition.Any -> CompiledCondition.Any(condition.conditions.map(::compileCondition))
                is RuleAst.Condition.All -> CompiledCondition.All(condition.conditions.map(::compileCondition))
                is RuleAst.Condition.Signal -> CompiledCondition.Signal(
                    condition.signalId,
                    condition.withinKm,
                    condition.confidence,
                    condition.sourceCount,
                    condition.sourceTypes,
                    condition.extra ?: emptyMap()
                )
                is RuleAst.Condition.Context -> CompiledCondition.Context(
                    condition.key,
                    condition.operator,
                    condition.value
                )
            }
        }
    }
}

@Serializable
sealed class CompiledCondition {
    @Serializable
    data class Any(val conditions: List<CompiledCondition>) : CompiledCondition()
    @Serializable
    data class All(val conditions: List<CompiledCondition>) : CompiledCondition()
    @Serializable
    data class Signal(
        val signalId: String,
        val withinKm: Double?,
        val confidence: Float?,
        val sourceCount: Int?,
        val sourceTypes: List<String>?,
        val extra: Map<String, Any>
    ) : CompiledCondition()
    @Serializable
    data class Context(
        val key: String,
        val operator: RuleAst.Operator,
        val value: Any
    ) : CompiledCondition()
}

@Serializable
data class CompiledRule(
    val id: String,
    val scope: RuleAst.Scope,
    val condition: CompiledCondition,
    val andCondition: CompiledCondition?,
    val tier: ScoreTier,
    val escalateTo: ScoreTier?,
    val escalateCondition: CompiledCondition?,
    val explainTemplate: String,
    val cooldownMs: Long,
    val hysteresisMs: Long
) {
    fun evaluate(context: EvaluationContext): EvaluationResult {
        val conditionMet = condition.evaluate(context)
        val andMet = andCondition?.evaluate(context) ?? true
        val baseMet = conditionMet && andMet
        
        var finalTier = if (baseMet) tier else null
        var escalated = false
        
        if (baseMet && escalateTo != null && escalateCondition != null) {
            if (escalateCondition!!.evaluate(context)) {
                finalTier = escalateTo
                escalated = true
            }
        }
        
        return EvaluationResult(
            ruleId = id,
            matched = baseMet,
            tier = finalTier,
            escalated = escalated,
            explain = if (baseMet) formatExplain(context) else null
        )
    }

    private fun formatExplain(context: EvaluationContext): String {
        // Template substitution
        return explainTemplate
            .replace("{distance}", context.getDistance()?.toString() ?: "unknown")
            .replace("{source_count}", context.getSourceCount()?.toString() ?: "0")
    }
}

// ============================================================================
// Baselines L2 (§7.2) - Per H3 cell × hour-of-week × layer
// ============================================================================

class BaselineEngine(
    private val scope: CoroutineScope
) {
    // In-memory baseline store (persisted to DB periodically)
    // Key: "h3CellRes7:layerId:hourOfWeek" -> BaselineStats
    private val baselines = ConcurrentHashMap<String, BaselineStats>()
    
    // Cold-start priors from aggregator (population statistics only)
    private val coldStartPriors = mutableMapOf<String, BaselineStats>()

    data class BaselineStats(
        val count: Long,
        val median: Double,
        val mad: Double,           // Median Absolute Deviation
        val ewma: Double,          // Exponentially Weighted Moving Average
        val ewmaVariance: Double,
        val lastUpdated: Instant,
        val cusum: Double = 0.0    // CUSUM for drift detection
    )

    fun updateBaseline(h3Cell: H3Index, layerId: String, value: Double, timestamp: Instant) {
        val hourOfWeek = timestamp.dayOfWeek.ordinal * 24 + timestamp.hour
        val key = "${h3Cell.cellId}:$layerId:$hourOfWeek"
        
        val current = baselines.getOrPut(key) { 
            coldStartPriors[key] ?: BaselineStats(0, 0.0, 0.0, 0.0, 0.0, timestamp) 
        }
        
        val newCount = current.count + 1
        val alpha = if (newCount < 100) 1.0 / newCount else 0.1
        
        val newMedian = current.median + alpha * (value - current.median)
        val deviation = kotlin.math.abs(value - newMedian)
        val newMad = current.mad + alpha * (deviation - current.mad)
        val newEwma = current.ewma + alpha * (value - current.ewma)
        val newEwmaVar = current.ewmaVariance + alpha * ((value - newEwma) * (value - newEwma) - current.ewmaVariance)
        
        // CUSUM for drift
        val cusum = maxOf(0.0, current.cusum + (value - newEwma) / maxOf(newMad, 1e-6) - 0.5)
        
        baselines[key] = current.copy(
            count = newCount,
            median = newMedian,
            mad = newMad,
            ewma = newEwma,
            ewmaVariance = newEwmaVar,
            lastUpdated = timestamp,
            cusum = cusum
        )
    }

    fun getBaseline(h3Cell: H3Index, layerId: String, timestamp: Instant): BaselineStats? {
        val hourOfWeek = timestamp.dayOfWeek.ordinal * 24 + timestamp.hour
        val key = "${h3Cell.cellId}:$layerId:$hourOfWeek"
        return baselines[key] ?: coldStartPriors[key]
    }

    fun getAnomalyScore(h3Cell: H3Index, layerId: String, value: Double, timestamp: Instant): Double {
        val baseline = getBaseline(h3Cell, layerId, timestamp) ?: return 0.0
        if (baseline.mad <= 0) return 0.0
        
        // Modified z-score using MAD
        val zScore = 0.6745 * (value - baseline.median) / baseline.mad
        return kotlin.math.max(0.0, kotlin.math.min(1.0, kotlin.math.abs(zScore) / 3.5)) // Clamp to ~3.5 MAD
    }

    fun loadColdStartPriors(priors: Map<String, BaselineStats>) {
        coldStartPriors.clear()
        coldStartPriors.putAll(priors)
    }
}

// ============================================================================
// Convergence L3 (§7.2) - Independent signals agreeing
// ============================================================================

class ConvergenceEngine(
    private val scope: CoroutineScope
) {
    // Per §7.2: "Distinct signal types co-occurring in an H3 neighborhood within a decaying time window"
    // Modeled on World Monitor cell-binning (3+ event types in 24h)
    
    data class ConvergenceSignal(
        val signalId: String,
        val h3Cell: H3Index,
        val timestamp: Instant,
        val strength: Double,  // 0-1
        val sourceId: String
    )

    private val recentSignals = ConcurrentHashMap<String, MutableList<ConvergenceSignal>>()

    fun addSignal(signal: ConvergenceSignal) {
        val key = "${signal.h3Cell.cellId}:${signal.signalId}"
        val list = recentSignals.getOrPut(key) { mutableListOf() }
        synchronized(list) {
            list.add(signal)
            // Prune old signals (keep 24h window)
            val cutoff = signal.timestamp.minus(24 * 60 * 60 * 1000)
            list.removeAll { it.timestamp < cutoff }
        }
    }

    fun computeConvergence(h3Cell: H3Index, timestamp: Instant): ConvergenceResult {
        val neighbors = h3Cell.kRing(1) + h3Cell // Cell + immediate neighbors
        val signalTypes = mutableSetOf<String>()
        var totalStrength = 0.0
        var signalCount = 0
        
        val cutoff = timestamp.minus(24 * 60 * 60 * 1000)
        
        neighbors.forEach { neighbor ->
            recentSignals.forEach { (key, signals) ->
                if (key.startsWith("${neighbor.cellId}:")) {
                    synchronized(signals) {
                        signals.filter { it.timestamp >= cutoff }.forEach { sig ->
                            signalTypes.add(sig.signalId)
                            totalStrength += sig.strength
                            signalCount++
                        }
                    }
                }
            }
        }
        
        val distinctTypes = signalTypes.size
        val avgStrength = if (signalCount > 0) totalStrength / signalCount else 0.0
        
        // Convergence score: more distinct types = higher convergence
        val convergenceScore = when {
            distinctTypes >= 3 -> 0.8 + avgStrength * 0.2
            distinctTypes == 2 -> 0.5 + avgStrength * 0.3
            distinctTypes == 1 -> 0.2 + avgStrength * 0.3
            else -> 0.0
        }
        
        return ConvergenceResult(
            h3Cell = h3Cell,
            distinctSignalTypes = distinctTypes,
            totalSignals = signalCount,
            avgStrength = avgStrength,
            convergenceScore = convergenceScore,
            contributingTypes = signalTypes.toList()
        )
    }

    data class ConvergenceResult(
        val h3Cell: H3Index,
        val distinctSignalTypes: Int,
        val totalSignals: Int,
        val avgStrength: Double,
        val convergenceScore: Double,  // 0-1
        val contributingTypes: List<String>
    )
}

// ============================================================================
// Fusion & Calibration L5 (§7.2)
// ============================================================================

class FusionCalibrationEngine(
    private val scope: CoroutineScope
) {
    // Monotone gradient-boosted trees or logistic stack (on-device)
    // Isotonic calibration using replay labels and user feedback
    
    data class FusionInput(
        val ruleScore: Double,           // L1: max rule tier contribution
        val baselineAnomaly: Double,     // L2: max anomaly across layers
        val convergenceScore: Double,    // L3: convergence result
        val learnedAnomaly: Double,      // L4: trajectory anomaly model (optional)
        val contextFeatures: Map<String, Double>  // Time, location, user prefs
    )

    data class CalibratedOutput(
        val score: Double,               // 0-1 calibrated
        val tier: ScoreTier,
        val confidence: Double,
        val featureContributions: Map<String, Double>  // For evidence
    )

    // Simplified isotonic calibration (production would use trained model)
    private val calibrationMap = mutableMapOf<Double, Double>()

    fun calibrate(input: FusionInput): CalibratedOutput {
        // Combine features (simplified linear combination for now)
        val rawScore = (input.ruleScore * 0.4 + 
                       input.baselineAnomaly * 0.2 + 
                       input.convergenceScore * 0.25 + 
                       input.learnedAnomaly * 0.15).coerceIn(0.0, 1.0)
        
        // Apply calibration (isotonic regression approximation)
        val calibrated = calibrationMap[rawScore] ?: rawScore
        
        // Tier thresholds (tuned to hit precision targets per §7.6)
        val tier = when {
            calibrated >= 0.85 -> ScoreTier.CRITICAL
            calibrated >= 0.65 -> ScoreTier.ELEVATED
            calibrated >= 0.35 -> ScoreTier.RELEVANT
            else -> ScoreTier.ALL_CLEAR
        }
        
        return CalibratedOutput(
            score = calibrated,
            tier = tier,
            confidence = 0.8, // Would come from model uncertainty
            featureContributions = mapOf(
                "rules" to input.ruleScore,
                "baselines" to input.baselineAnomaly,
                "convergence" to input.convergenceScore,
                "learned" to input.learnedAnomaly
            )
        )
    }

    fun updateCalibration(rawScore: Double, trueLabel: Double) {
        // Isotonic regression update (simplified)
        calibrationMap[rawScore] = trueLabel
    }
}

// ============================================================================
// Governance L6 (§7.6) - Alert budgets, hysteresis, dedupe
// ============================================================================

class GovernanceEngine(
    private val scope: CoroutineScope
) {
    data class GovernanceConfig(
        val maxElevatedPerDay: Int = 3,        // LC-5
        val criticalRequiresDualSignal: Boolean = true,
        val hysteresisMinutes: Int = 15,
        val mergeWindowMinutes: Int = 30,
        val cooldownMinutes: Int = 60
    )

    private val config = GovernanceConfig()
    private val alertHistory = mutableListOf<AlertRecord>()
    private val activeSituations = ConcurrentHashMap<String, Situation>()

    data class AlertRecord(
        val timestamp: Instant,
        val tier: ScoreTier,
        val zoneId: String,
        val situationId: String,
        val userAction: UserAction? = null
    )

    enum class UserAction { CONFIRM, DISMISS, MUTE_ZONE }

    data class Situation(
        val situationId: String,
        val zoneId: String,
        val tier: ScoreTier,
        val score: Double,
        val evidence: List<Evidence>,
        val startedAt: Instant,
        val lastUpdated: Instant,
        val alertCount: Int = 1,
        val mergedSituationIds: MutableList<String> = mutableListOf()
    )

    fun evaluate(score: Score, zoneId: String): GovernanceResult {
        val now = Instant.now()
        
        // Check alert budget
        val todayElevated = alertHistory.count { 
            it.tier == ScoreTier.ELEVATED && 
            it.timestamp.dayOfYear == now.dayOfYear &&
            it.timestamp.year == now.year
        }
        
        val budgetExceeded = todayElevated >= config.maxElevatedPerDay && 
                           score.tier == ScoreTier.ELEVATED
        
        // Check dual-signal for CRITICAL
        val dualSignalMet = score.evidence.count { it.supports } >= 2 ||
                           score.evidence.any { it.sourceId.startsWith("official-") }
        
        val criticalAllowed = score.tier != ScoreTier.CRITICAL || 
                             !config.criticalRequiresDualSignal || 
                             dualSignalMet
        
        // Find or create situation
        val situationKey = "${zoneId}_${score.tier}"
        val situation = activeSituations.getOrPut(situationKey) {
            Situation(
                situationId = java.util.UUID.randomUUID().toString(),
                zoneId = zoneId,
                tier = score.tier,
                score = score.value,
                evidence = score.evidence,
                startedAt = now,
                lastUpdated = now
            )
        }
        
        // Update existing situation
        situation.lastUpdated = now
        situation.score = max(situation.score, score.value)
        situation.tier = maxByTier(situation.tier, score.tier)
        situation.evidence = mergeEvidence(situation.evidence, score.evidence)
        
        // Check merge window
        if (situation.alertCount > 0 && 
            now.minus(situation.lastUpdated).inWholeMinutes < config.mergeWindowMinutes) {
            situation.alertCount++
            return GovernanceResult(
                shouldAlert = false,
                reason = "merged",
                situation = situation,
                tier = situation.tier
            )
        }
        
        // Check cooldown
        val recentSameTier = alertHistory.any { 
            it.tier == score.tier && 
            it.zoneId == zoneId &&
            now.minus(it.timestamp).inWholeMinutes < config.cooldownMinutes
        }
        
        if (recentSameTier) {
            return GovernanceResult(
                shouldAlert = false,
                reason = "cooldown",
                situation = situation,
                tier = score.tier
            )
        }
        
        // Check budget
        if (budgetExceeded) {
            return GovernanceResult(
                shouldAlert = false,
                reason = "budget_exceeded",
                situation = situation,
                tier = ScoreTier.RELEVANT  // Downgrade
            )
        }
        
        // Check critical requirements
        if (!criticalAllowed) {
            return GovernanceResult(
                shouldAlert = false,
                reason = "dual_signal_required",
                situation = situation,
                tier = ScoreTier.ELEVATED  // Downgrade
            )
        }
        
        // Fire alert
        alertHistory.add(AlertRecord(now, score.tier, zoneId, situation.situationId))
        situation.alertCount++
        
        // Prune old history (keep 30 days)
        val cutoff = now.minus(30 * 24 * 60 * 60 * 1000)
        alertHistory.removeAll { it.timestamp < cutoff }
        
        return GovernanceResult(
            shouldAlert = true,
            reason = "alert_fired",
            situation = situation,
            tier = score.tier
        )
    }

    fun recordUserAction(situationId: String, action: UserAction) {
        alertHistory.lastOrNull()?.let { record ->
            // Update last record (in practice, find by situationId)
        }
        
        // Feedback loop: adjust thresholds per §7.7
        when (action) {
            UserAction.DISMISS -> { /* Lower sensitivity for this pattern */ }
            UserAction.MUTE_ZONE -> { /* Mute zone for configured period */ }
            UserAction.CONFIRM -> { /* Reinforce pattern */ }
        }
    }

    private fun maxByTier(a: ScoreTier, b: ScoreTier): ScoreTier = 
        if (a.ordinal > b.ordinal) a else b

    private fun mergeEvidence(existing: List<Evidence>, new: List<Evidence>): List<Evidence> {
        val bySignal = mutableMapOf<String, Evidence>()
        (existing + new).forEach { e ->
            val current = bySignal[e.signalId]
            if (current == null || e.contribution > current.contribution) {
                bySignal[e.signalId] = e
            }
        }
        return bySignal.values.toList()
    }

    data class GovernanceResult(
        val shouldAlert: Boolean,
        val reason: String,
        val situation: Situation,
        val tier: ScoreTier
    )
}

// ============================================================================
// Main Priority Engine orchestrating all layers
// ============================================================================

class PriorityEngine(
    private val scope: CoroutineScope,
    private val rules: List<CompiledRule>,
    private val baselineEngine: BaselineEngine,
    private val convergenceEngine: ConvergenceEngine,
    private val fusionEngine: FusionCalibrationEngine,
    private val governanceEngine: GovernanceEngine
) {
    data class EvaluationContext(
        val zoneId: String,
        val h3Cells: List<H3Index>,
        val timestamp: Instant,
        val activeSignals: Map<String, SignalState>,
        val userRules: List<CompiledRule>,
        val distance: Double? = null,
        val sourceCount: Int? = null
    ) {
        fun getDistance() = distance
        fun getSourceCount() = sourceCount
    }

    data class SignalState(
        val signalId: String,
        val present: Boolean,
        val strength: Double,
        val sourceId: String,
        val timestamp: Instant,
        val freshness: Long  // milliseconds
    )

    fun evaluate(context: EvaluationContext): Score {
        val now = Instant.now()
        
        // L0: Context - Watch Zones, assets, user rules, quiet hours
        val applicableRules = rules.filter { rule ->
            matchesScope(rule.scope, context) && 
            !isInQuietHours(rule, context.timestamp)
        }
        
        // L1: Rules - Deterministic triggers
        val ruleResults = applicableRules.map { it.evaluate(context) }
        val maxRuleTier = ruleResults.filter { it.matched }.maxByOrNull { it.tier.ordinal }?.tier
        val ruleScore = maxRuleTier?.ordinal?.let { it / 4.0 } ?: 0.0  // Normalize to 0-1
        
        // L2: Baselines - What is normal here and now
        var maxBaselineAnomaly = 0.0
        context.h3Cells.forEach { cell ->
            context.activeSignals.values.forEach { signal ->
                val anomaly = baselineEngine.getAnomalyScore(cell, signal.sourceId, signal.strength, now)
                maxBaselineAnomaly = maxOf(maxBaselineAnomaly, anomaly)
            }
        }
        
        // L3: Convergence - Independent signals agreeing
        var maxConvergence = 0.0
        context.h3Cells.forEach { cell ->
            val conv = convergenceEngine.computeConvergence(cell, now)
            maxConvergence = maxOf(maxConvergence, conv.convergenceScore)
        }
        
        // L4: Learned models (placeholder - trajectory anomaly)
        val learnedAnomaly = 0.0
        
        // L5: Fusion & Calibration
        val fusionInput = FusionCalibrationEngine.FusionInput(
            ruleScore = ruleScore,
            baselineAnomaly = maxBaselineAnomaly,
            convergenceScore = maxConvergence,
            learnedAnomaly = learnedAnomaly,
            contextFeatures = mapOf(
                "hour" to now.hour.toDouble(),
                "dayOfWeek" to now.dayOfWeek.ordinal.toDouble()
            )
        )
        val calibrated = fusionEngine.calibrate(fusionInput)
        
        // Build evidence
        val evidence = buildEvidence(context, ruleResults, maxBaselineAnomaly, maxConvergence, calibrated)
        
        // Create score
        val score = Score(
            scoreId = java.util.UUID.randomUUID().toString(),
            zoneId = context.zoneId,
            tier = calibrated.tier,
            value = calibrated.score,
            evidence = evidence,
            expires = now.plus(30 * 60 * 1000), // 30 min default
            modelVersions = mapOf("priority" to "1.0"),
            actions = buildActions(calibrated.tier, context.zoneId)
        )
        
        // L6: Governance
        val governanceResult = governanceEngine.evaluate(score, context.zoneId)
        
        return if (governanceResult.shouldAlert) {
            score.copy(tier = governanceResult.tier)
        } else if (governanceResult.reason == "budget_exceeded" || governanceResult.reason == "dual_signal_required") {
            score.copy(tier = governanceResult.tier)
        } else {
            // Merged or cooldown - return score but mark as not alerting
            score.copy(tier = ScoreTier.ALL_CLEAR)
        }
    }

    private fun matchesScope(scope: RuleAst.Scope, context: EvaluationContext): Boolean = when (scope) {
        is RuleAst.Scope.Zone -> scope.zoneId == context.zoneId
        is RuleAst.Scope.Global -> true
        is RuleAst.Scope.H3Cell -> context.h3Cells.any { it.cellId == scope.cell.cellId }
    }

    private fun isInQuietHours(rule: CompiledRule, timestamp: Instant): Boolean {
        // Check zone quiet hours - implementation depends on zone config
        return false
    }

    private fun buildEvidence(
        context: EvaluationContext,
        ruleResults: List<CompiledRule.EvaluationResult>,
        baselineAnomaly: Double,
        convergenceScore: Double,
        calibrated: FusionCalibrationEngine.CalibratedOutput
    ): List<Evidence> {
        val evidence = mutableListOf<Evidence>()
        
        // Rule evidence
        ruleResults.filter { it.matched }.forEach { result ->
            evidence.add(Evidence(
                evidenceId = java.util.UUID.randomUUID().toString(),
                signalId = result.ruleId,
                sourceId = "rules_engine",
                observedAt = context.timestamp,
                freshness = 0,
                contribution = calibrated.featureContributions["rules"] ?: 0.0,
                supports = true,
                description = result.explain ?: "Rule ${result.ruleId} matched",
                metadata = emptyMap()
            ))
        }
        
        // Baseline evidence
        if (baselineAnomaly > 0.3) {
            evidence.add(Evidence(
                evidenceId = java.util.UUID.randomUUID().toString(),
                signalId = "baseline_anomaly",
                sourceId = "baseline_engine",
                observedAt = context.timestamp,
                freshness = 0,
                contribution = calibrated.featureContributions["baselines"] ?: 0.0,
                supports = true,
                description = "Activity %.0f%% above normal baseline".format(baselineAnomaly * 100),
                metadata = emptyMap()
            ))
        }
        
        // Convergence evidence
        if (convergenceScore > 0.3) {
            evidence.add(Evidence(
                evidenceId = java.util.UUID.randomUUID().toString(),
                signalId = "convergence",
                sourceId = "convergence_engine",
                observedAt = context.timestamp,
                freshness = 0,
                contribution = calibrated.featureContributions["convergence"] ?: 0.0,
                supports = true,
                description = "Multiple independent signals converging",
                metadata = emptyMap()
            ))
        }
        
        return evidence
    }

    private fun buildActions(tier: ScoreTier, zoneId: String): List<Action> {
        return when (tier) {
            ScoreTier.CRITICAL -> listOf(
                Action("call_emergency", "Call Emergency", "intent:CALL_EMERGENCY", emptyMap(), true),
                Action("share_location", "Share Location", "intent:SHARE_LOCATION", mapOf("zone" to zoneId), true),
                Action("open_guidance", "Open Official Guidance", "intent:OPEN_GUIDANCE", emptyMap(), false)
            )
            ScoreTier.ELEVATED -> listOf(
                Action("view_details", "View Details", "intent:VIEW_DETAILS", mapOf("zone" to zoneId), false),
                Action("mute_zone", "Mute Zone", "intent:MUTE_ZONE", mapOf("zone" to zoneId), true)
            )
            else -> emptyList()
        }
    }
}