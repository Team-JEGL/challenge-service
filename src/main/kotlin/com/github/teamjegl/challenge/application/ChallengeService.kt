package com.github.teamjegl.challenge.application

import com.github.teamjegl.challenge.domain.Challenge
import com.github.teamjegl.challenge.domain.ChallengeStatus
import com.github.teamjegl.challenge.domain.Completion
import com.github.teamjegl.challenge.domain.Definition
import com.github.teamjegl.challenge.domain.Participation
import com.github.teamjegl.challenge.domain.ParticipationMode
import com.github.teamjegl.challenge.domain.ParticipationStatus
import com.github.teamjegl.challenge.domain.Progress
import com.github.teamjegl.challenge.domain.ProgressMode
import com.github.teamjegl.challenge.domain.Reward
import com.github.teamjegl.challenge.domain.RewardKind
import com.github.teamjegl.challenge.domain.uuid7
import java.time.Clock
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.UUID

private const val HTTP_SERVICE_UNAVAILABLE = 503

enum class Failure(
    val status: Int,
) {
    CHALLENGE_NOT_FOUND(404),
    PARTICIPATION_NOT_FOUND(404),
    CHALLENGE_ALREADY_JOINED(409),
    CHALLENGE_ALREADY_COMPLETED(409),
    CHALLENGE_NOT_OPEN(409),
    CHALLENGE_DRAFT_EXPIRED(409),
    CHALLENGE_COMPLETION_NOT_ALLOWED(409),
    CHALLENGE_BADGE_REWARD_NOT_ELIGIBLE(409),
    IDEMPOTENCY_KEY_MISMATCH(422),
    IDEMPOTENCY_REQUEST_IN_PROGRESS(409),
    PAGINATION_CURSOR_INVALID(400),
    AUTH_MFA_REQUIRED(403),
    AUTH_FORBIDDEN(403),
    DEPENDENCY_UNAVAILABLE(HTTP_SERVICE_UNAVAILABLE),
}

fun interface BadgeRewardEligibilityVerifier {
    /**
     * Returns `true` only when every badge ID in [badgeIds] is confirmed eligible for public challenge rewards.
     * Returns `false` when verification succeeded for every badge and at least one is ineligible.
     * Must fail closed by throwing [ChallengeFailure] with [Failure.DEPENDENCY_UNAVAILABLE] on any error.
     */
    fun allEligible(badgeIds: List<String>): Boolean
}

class ChallengeFailure(
    val failure: Failure,
) : RuntimeException(failure.name)

data class WriteRequest(
    val userId: UUID,
    val key: UUID,
    val fingerprint: String,
)

data class SystemProgress(
    val eventId: UUID,
    val challengeId: UUID,
    val userId: UUID,
    val increment: Int,
)

data class CompletionEvent(
    val eventId: UUID,
    val challenge: Challenge,
    val participation: Participation,
    val completion: Completion,
    val cause: UUID?,
)

data class CatalogQuery(
    val status: ChallengeStatus,
    val page: Int,
    val size: Int,
    val sort: String,
)

data class HistoryQuery(
    val userId: UUID,
    val status: ParticipationStatus?,
    val after: UUID?,
    val limit: Int,
    val now: Instant,
)

interface ChallengeStore {
    fun <T : Any> transaction(block: () -> T): T

    fun <T : Any> idempotent(
        request: WriteRequest,
        type: Class<T>,
        block: () -> T,
    ): T

    fun challenge(
        id: UUID,
        forUpdate: Boolean = false,
    ): Challenge?

    fun catalog(query: CatalogQuery): Pair<List<Challenge>, Long>

    fun insert(challenge: Challenge)

    fun publish(
        id: UUID,
        now: Instant,
    ): Boolean

    fun participation(
        id: UUID,
        userId: UUID,
    ): Participation?

    fun history(query: HistoryQuery): List<Pair<Participation, Challenge>>

    fun findOrJoin(participation: Participation): Participation

    fun save(participation: Participation)

    fun record(event: CompletionEvent)

    fun acceptEvent(
        event: SystemProgress,
        now: Instant,
    ): Boolean
}

@Suppress("TooManyFunctions") // Keep the trusted application ports alongside the HTTP use cases.
class ChallengeService(
    private val store: ChallengeStore,
    private val clock: Clock,
    private val hiddenRewardsEnabled: () -> Boolean = { false },
    private val badgeEligibilityVerifier: BadgeRewardEligibilityVerifier =
        BadgeRewardEligibilityVerifier { throw ChallengeFailure(Failure.DEPENDENCY_UNAVAILABLE) },
    private val badgeEligibilityVerificationEnabled: () -> Boolean = { true },
) {
    fun create(
        user: UUID,
        key: UUID,
        definition: Definition,
    ): Challenge {
        definition.validate()
        return store
            .idempotent(WriteRequest(user, key, "create"), Challenge::class.java) {
                // Checked only for new creations so a replay still returns the stored response after the flag is turned off.
                require(definition.rewards.none(Reward::hidden) || hiddenRewardsEnabled())
                verifyBadgeRewards(definition)
                val now = now()
                Challenge(uuid7(now), 1, definition, ChallengeStatus.DRAFT, now, now).also(store::insert)
            }.also {
                // The key's identity is the stored definition, not a serialized form, so a replay survives model or mapper changes.
                if (it.definition != definition) throw ChallengeFailure(Failure.IDEMPOTENCY_KEY_MISMATCH)
            }
    }

    fun publish(id: UUID): Boolean =
        store.transaction {
            val challenge = store.challenge(id, forUpdate = true)
            val now = now()
            if (challenge?.status == ChallengeStatus.DRAFT && !hasEnded(challenge, now)) {
                verifyBadgeRewards(challenge.definition)
                store.publish(id, now)
            } else {
                false
            }
        }

    fun publishDraft(id: UUID): Challenge =
        store.transaction {
            val challenge = store.challenge(id, forUpdate = true) ?: throw ChallengeFailure(Failure.CHALLENGE_NOT_FOUND)
            when (challenge.status) {
                ChallengeStatus.PUBLISHED -> {
                    challenge
                }

                ChallengeStatus.CLOSED -> {
                    throw ChallengeFailure(Failure.CHALLENGE_NOT_OPEN)
                }

                ChallengeStatus.DRAFT -> {
                    val now = now()
                    if (hasEnded(challenge, now)) throw ChallengeFailure(Failure.CHALLENGE_DRAFT_EXPIRED)
                    verifyBadgeRewards(challenge.definition)
                    check(store.publish(id, now))
                    challenge.copy(status = ChallengeStatus.PUBLISHED, updatedAt = now)
                }
            }
        }

    // Checks every BADGE reward (including hidden: true) against reward-service; fail-closed when disabled or unavailable.
    private fun verifyBadgeRewards(definition: Definition) {
        val badgeIds =
            definition.rewards
                .asSequence()
                .filter { it.kind == RewardKind.BADGE }
                .map { requireNotNull(it.badgeId) }
                .distinct()
                .toList()
        if (badgeIds.isEmpty()) return
        if (!badgeEligibilityVerificationEnabled()) {
            throw ChallengeFailure(Failure.DEPENDENCY_UNAVAILABLE)
        }
        if (!badgeEligibilityVerifier.allEligible(badgeIds)) {
            throw ChallengeFailure(Failure.CHALLENGE_BADGE_REWARD_NOT_ELIGIBLE)
        }
    }

    private fun hasEnded(
        challenge: Challenge,
        now: Instant,
    ): Boolean {
        val endsAt = challenge.definition.period.endsAt
        return endsAt != null && now >= endsAt
    }

    fun publicChallenge(id: UUID): Challenge =
        store.challenge(id)?.takeIf { it.status != ChallengeStatus.DRAFT }
            ?: throw ChallengeFailure(Failure.CHALLENGE_NOT_FOUND)

    // Administrators read drafts too; authorization happens before this call.
    fun adminChallenge(id: UUID): Challenge = store.challenge(id) ?: throw ChallengeFailure(Failure.CHALLENGE_NOT_FOUND)

    fun catalog(query: CatalogQuery): Pair<List<Challenge>, Long> = store.transaction { store.catalog(query) }

    fun history(query: HistoryQuery): List<Pair<Participation, Challenge>> = store.history(query)

    fun now(): Instant = clock.instant().truncatedTo(ChronoUnit.MILLIS)

    fun join(
        user: UUID,
        key: UUID,
        challengeId: UUID,
    ): Participation =
        store.idempotent(WriteRequest(user, key, "join/$challengeId"), Participation::class.java) {
            val now = now()
            val challenge = openChallenge(challengeId, now)
            val candidate = newParticipation(challenge, user, now)
            if (challenge.definition.participationMode != ParticipationMode.MANUAL ||
                store.findOrJoin(candidate).participationId != candidate.participationId
            ) {
                throw ChallengeFailure(Failure.CHALLENGE_ALREADY_JOINED)
            }
            candidate
        }

    fun complete(
        user: UUID,
        key: UUID,
        participationId: UUID,
    ): Completion =
        store.idempotent(WriteRequest(user, key, "complete/$participationId"), Completion::class.java) {
            val participation =
                store.participation(participationId, user)
                    ?: throw ChallengeFailure(Failure.PARTICIPATION_NOT_FOUND)
            val now = now()
            val challenge = openChallenge(participation.challengeId, now)
            checkMode(challenge, ProgressMode.MANUAL)
            advance(challenge, participation, 1, now)
                ?: error("Direct completion must reach the target")
        }

    fun submitProgress(
        actor: UUID,
        key: UUID,
        challengeId: UUID,
        userId: UUID,
        increment: Int,
    ) {
        store.idempotent(WriteRequest(actor, key, "progress/$challengeId/$userId/$increment"), Boolean::class.javaObjectType) {
            applyProgress(SystemProgress(uuid7(now()), challengeId, userId, increment))
            true
        }
    }

    // Inbound adapters must route only events that are approved for the selected challenge.
    fun progress(event: SystemProgress): Unit =
        store.transaction {
            applyProgress(event)
        }

    private fun applyProgress(event: SystemProgress) {
        require(event.increment > 0)
        val now = now()
        val challenge = openChallenge(event.challengeId, now)
        checkMode(challenge, ProgressMode.SYSTEM_EVENT)
        if (store.acceptEvent(event, now)) {
            val candidate = newParticipation(challenge, event.userId, now)
            val participation = store.findOrJoin(candidate)
            if (participation.participationId == candidate.participationId &&
                challenge.definition.participationMode == ParticipationMode.MANUAL
            ) {
                throw ChallengeFailure(Failure.PARTICIPATION_NOT_FOUND)
            }
            val advancedAt = maxOf(now(), participation.joinedAt)
            if (!challenge.definition.period.contains(advancedAt)) throw ChallengeFailure(Failure.CHALLENGE_NOT_OPEN)
            if (participation.status(challenge, advancedAt) == ParticipationStatus.ACTIVE) {
                advance(challenge, participation, event.increment, advancedAt, event.eventId)
            }
        }
    }

    // A trusted trigger can enroll a user in an automatic challenge with manual completion.
    fun enroll(
        challengeId: UUID,
        user: UUID,
    ): Participation =
        store.transaction {
            val now = now()
            val challenge = openChallenge(challengeId, now)
            if (challenge.definition.participationMode != ParticipationMode.AUTOMATIC) {
                throw ChallengeFailure(Failure.CHALLENGE_COMPLETION_NOT_ALLOWED)
            }
            store.findOrJoin(newParticipation(challenge, user, now))
        }

    private fun openChallenge(
        id: UUID,
        now: Instant,
    ): Challenge =
        publicChallenge(id).also {
            if (it.status != ChallengeStatus.PUBLISHED || !it.definition.period.contains(now)) {
                throw ChallengeFailure(Failure.CHALLENGE_NOT_OPEN)
            }
        }

    private fun checkMode(
        challenge: Challenge,
        mode: ProgressMode,
    ) {
        if (challenge.definition.progressMode != mode) {
            throw ChallengeFailure(Failure.CHALLENGE_COMPLETION_NOT_ALLOWED)
        }
    }

    private fun newParticipation(
        challenge: Challenge,
        user: UUID,
        now: Instant,
    ): Participation =
        Participation(uuid7(now), challenge.challengeId, user, challenge.definition.target?.let { Progress(0, it) }, 0, now, null)

    private fun advance(
        challenge: Challenge,
        participation: Participation,
        increment: Int,
        now: Instant,
        cause: UUID? = null,
    ): Completion? {
        if (participation.status(challenge, now) == ParticipationStatus.COMPLETED) {
            throw ChallengeFailure(Failure.CHALLENGE_ALREADY_COMPLETED)
        }
        val progress =
            participation.progress?.let {
                it.copy(current = minOf(it.target.toLong(), it.current.toLong() + increment).toInt())
            }
        if (progress != null && progress.current < progress.target) {
            store.save(participation.copy(progress = progress))
            return null
        }
        val completion = Completion(uuid7(now), participation.participationId, participation.completionCount + 1, now)
        store.save(participation.copy(progress = progress, completionCount = completion.completionSequence, lastCompletedAt = now))
        store.record(CompletionEvent(uuid7(now), challenge, participation, completion, cause))
        return completion
    }
}
