package com.github.teamjegl.challenge.domain

import java.time.Instant
import java.time.LocalDate
import java.time.LocalTime
import java.time.ZoneId
import java.util.UUID

enum class ChallengeType { COMPLETION, CUMULATIVE, RECURRING }

enum class ParticipationMode { MANUAL, AUTOMATIC }

enum class ProgressMode { MANUAL, SYSTEM_EVENT }

enum class PeriodKind { ALWAYS, LIMITED }

enum class ChallengeStatus { DRAFT, PUBLISHED, CLOSED }

enum class ParticipationStatus { ACTIVE, COMPLETED, EXPIRED }

enum class RewardKind { EXPERIENCE, POINT, BADGE }

private const val MAX_TIMESTAMP = 0xFFFF_FFFF_FFFFL
private const val VERSION_BITS = 0x7000L
private const val RANDOM_MASK = 0xFFFL

private val uuidPattern = Regex("^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")

fun isUuid7(value: String): Boolean = uuidPattern.matches(value)

fun uuid7(now: Instant): UUID {
    val timestamp = now.toEpochMilli()
    require(timestamp in 0..MAX_TIMESTAMP)
    val random = UUID.randomUUID()
    return UUID((timestamp shl 16) or VERSION_BITS or (random.mostSignificantBits and RANDOM_MASK), random.leastSignificantBits)
}

data class Period(
    val kind: PeriodKind,
    val startsAt: Instant?,
    val endsAt: Instant?,
) {
    fun validate() {
        when (kind) {
            PeriodKind.ALWAYS -> require(startsAt == null && endsAt == null)
            PeriodKind.LIMITED -> require(startsAt != null && endsAt != null && startsAt < endsAt)
        }
    }

    fun contains(now: Instant): Boolean = kind == PeriodKind.ALWAYS || (now >= requireNotNull(startsAt) && now < requireNotNull(endsAt))
}

data class Recurrence(
    val resetLocalTime: String,
    val timeZone: String,
) {
    fun validate() {
        LocalTime.parse(resetLocalTime)
        require(timeZone in ZoneId.getAvailableZoneIds())
    }

    fun cycle(now: Instant): LocalDate {
        val zone = ZoneId.of(timeZone)
        val localDate = now.atZone(zone).toLocalDate()
        val boundary = localDate.atTime(LocalTime.parse(resetLocalTime)).atZone(zone).toInstant()
        return if (now < boundary) localDate.minusDays(1) else localDate
    }
}

data class Reward(
    val kind: RewardKind,
    val amount: Long? = null,
    val badgeId: String? = null,
) {
    fun validate() {
        when (kind) {
            RewardKind.BADGE -> require(amount == null && badgeId != null && isUuid7(badgeId))
            RewardKind.EXPERIENCE, RewardKind.POINT -> require(badgeId == null && amount != null && amount > 0)
        }
    }
}

data class Definition(
    val title: String,
    val description: String,
    val type: ChallengeType,
    val participationMode: ParticipationMode,
    val progressMode: ProgressMode,
    val period: Period,
    val target: Int?,
    val recurrence: Recurrence?,
    val rewards: List<Reward>,
) {
    fun validate() {
        require(title.isNotBlank() && title.length <= 100)
        require(description.length <= 2000 && rewards.size <= 20)
        require(if (type == ChallengeType.CUMULATIVE) target != null && target > 0 else target == null)
        require((type == ChallengeType.RECURRING) == (recurrence != null))
        period.validate()
        recurrence?.validate()
        rewards.forEach(Reward::validate)
    }
}

data class Challenge(
    val challengeId: UUID,
    val version: Int,
    val definition: Definition,
    val status: ChallengeStatus,
    val createdAt: Instant,
    val updatedAt: Instant,
)

data class Participation(
    val participationId: UUID,
    val challengeId: UUID,
    val userId: UUID,
    val progress: Progress?,
    val completionCount: Int,
    val joinedAt: Instant,
    val lastCompletedAt: Instant?,
) {
    fun status(
        challenge: Challenge,
        now: Instant,
    ): ParticipationStatus =
        when {
            lastCompletedAt != null && challenge.definition.recurrence == null -> ParticipationStatus.COMPLETED

            challenge.status == ChallengeStatus.CLOSED ||
                challenge.definition.period.endsAt
                    ?.let { now >= it } == true -> ParticipationStatus.EXPIRED

            lastCompletedAt != null && challenge.definition.recurrence?.cycle(lastCompletedAt) ==
                challenge.definition.recurrence?.cycle(now) -> ParticipationStatus.COMPLETED

            else -> ParticipationStatus.ACTIVE
        }
}

data class Progress(
    val current: Int,
    val target: Int,
)

data class Completion(
    val completionId: UUID,
    val participationId: UUID,
    val completionSequence: Int,
    val completedAt: Instant,
)
