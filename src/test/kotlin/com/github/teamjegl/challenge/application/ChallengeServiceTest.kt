package com.github.teamjegl.challenge.application

import com.github.teamjegl.challenge.domain.Challenge
import com.github.teamjegl.challenge.domain.ChallengeStatus
import com.github.teamjegl.challenge.domain.ChallengeType
import com.github.teamjegl.challenge.domain.Definition
import com.github.teamjegl.challenge.domain.Participation
import com.github.teamjegl.challenge.domain.ParticipationMode
import com.github.teamjegl.challenge.domain.Period
import com.github.teamjegl.challenge.domain.PeriodKind
import com.github.teamjegl.challenge.domain.ProgressMode
import com.github.teamjegl.challenge.domain.Reward
import com.github.teamjegl.challenge.domain.RewardKind
import com.github.teamjegl.challenge.domain.uuid7
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.mockito.Mockito.never
import org.mockito.Mockito.verify
import org.mockito.Mockito.verifyNoInteractions
import org.mockito.Mockito.`when`
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset

class ChallengeServiceTest {
    private val now = Instant.parse("2026-11-28T10:00:00Z")
    private val id = uuid7(now)
    private val delegate = mock(ChallengeStore::class.java)
    private val store =
        object : ChallengeStore by delegate {
            override fun <T : Any> transaction(block: () -> T): T = block()

            override fun <T : Any> idempotent(
                request: WriteRequest,
                type: Class<T>,
                block: () -> T,
            ): T = block()
        }
    private val service = ChallengeService(store, Clock.fixed(now, ZoneOffset.UTC))

    @Test
    fun `publication returns the existing published definition on retry`() {
        val published = challenge(ChallengeStatus.PUBLISHED)
        `when`(delegate.publish(id, now)).thenReturn(true)
        `when`(delegate.challenge(id, forUpdate = true)).thenReturn(challenge(ChallengeStatus.DRAFT), published)

        assertThat(service.publishDraft(id)).isEqualTo(published)
        assertThat(service.publishDraft(id)).isEqualTo(published)
        verify(delegate).publish(id, now)
    }

    @Test
    fun `publication rejects a closed definition`() {
        `when`(delegate.challenge(id, forUpdate = true)).thenReturn(challenge(ChallengeStatus.CLOSED))

        assertThatThrownBy { service.publishDraft(id) }.isInstanceOfSatisfying(ChallengeFailure::class.java) {
            assertThat(it.failure).isEqualTo(Failure.CHALLENGE_NOT_OPEN)
        }
    }

    @Test
    fun `publication rejects a draft at its exclusive end time`() {
        val draft = challenge(ChallengeStatus.DRAFT)
        val definition = draft.definition.copy(period = Period(PeriodKind.LIMITED, now.minusSeconds(1), now))
        `when`(delegate.challenge(id, forUpdate = true)).thenReturn(draft.copy(definition = definition))

        assertThatThrownBy { service.publishDraft(id) }.isInstanceOfSatisfying(ChallengeFailure::class.java) {
            assertThat(it.failure).isEqualTo(Failure.CHALLENGE_DRAFT_EXPIRED)
            assertThat(it.failure.status).isEqualTo(409)
        }
        assertThat(service.publish(id)).isFalse()
        verify(delegate, never()).publish(id, now)
    }

    @Test
    fun `progress rejects a nonpositive increment before touching participation`() {
        assertThatThrownBy { service.submitProgress(id, id, id, id, 0) }.isInstanceOf(IllegalArgumentException::class.java)
        verifyNoInteractions(delegate)
    }

    @Test
    fun `progress rejects a manual completion definition`() {
        `when`(delegate.challenge(id)).thenReturn(challenge(ChallengeStatus.PUBLISHED))

        assertThatThrownBy { service.submitProgress(id, id, id, id, 1) }.isInstanceOfSatisfying(ChallengeFailure::class.java) {
            assertThat(it.failure).isEqualTo(Failure.CHALLENGE_COMPLETION_NOT_ALLOWED)
        }
    }

    @Test
    fun `progress uses the clock after locking a concurrently joined participation`() {
        val published = challenge(ChallengeStatus.PUBLISHED)
        val joinedAt = now.plusSeconds(1)
        val completedAt = joinedAt.plusSeconds(1)
        val event = SystemProgress(uuid7(now), id, uuid7(now), 1)
        val clock = mock(Clock::class.java)
        lateinit var recorded: CompletionEvent
        val lockedStore =
            object : ChallengeStore by store {
                override fun findOrJoin(participation: Participation): Participation {
                    `when`(clock.instant()).thenReturn(completedAt)
                    return participation.copy(participationId = uuid7(joinedAt), joinedAt = joinedAt)
                }

                override fun record(event: CompletionEvent) {
                    recorded = event
                }
            }
        `when`(clock.instant()).thenReturn(now)
        val definition = published.definition.copy(progressMode = ProgressMode.SYSTEM_EVENT)
        `when`(delegate.challenge(id)).thenReturn(published.copy(definition = definition))
        `when`(delegate.acceptEvent(event, now)).thenReturn(true)

        ChallengeService(lockedStore, clock).progress(event)

        assertThat(recorded.participation.joinedAt).isEqualTo(joinedAt)
        assertThat(recorded.completion.completedAt).isEqualTo(completedAt)
    }

    @Test
    fun `hidden reward creation follows the flag and leaves visible rewards alone`() {
        val definition = challenge(ChallengeStatus.DRAFT).definition
        val hidden = definition.copy(rewards = listOf(Reward(RewardKind.POINT, amount = 1, hidden = true)))
        var enabled = false
        val flagged = ChallengeService(store, Clock.fixed(now, ZoneOffset.UTC), hiddenRewardsEnabled = { enabled })

        assertThatThrownBy { flagged.create(id, id, hidden) }.isInstanceOf(IllegalArgumentException::class.java)
        verifyNoInteractions(delegate)
        assertThat(flagged.create(id, id, definition).definition).isEqualTo(definition)
        enabled = true
        assertThat(
            flagged
                .create(id, id, hidden)
                .definition.rewards
                .single()
                .hidden,
        ).isTrue()
    }

    @Test
    fun `badge eligibility verification checks distinct badges on create and publish and fails closed when disabled`() {
        val badgeA = uuid7(now).toString()
        val badgeB = uuid7(now.plusMillis(1)).toString()
        val withBadges =
            challenge(ChallengeStatus.DRAFT).definition.copy(
                rewards =
                    listOf(
                        Reward(RewardKind.EXPERIENCE, amount = 5),
                        Reward(RewardKind.BADGE, badgeId = badgeA),
                        Reward(RewardKind.BADGE, badgeId = badgeA),
                        Reward(RewardKind.BADGE, badgeId = badgeB, hidden = true),
                    ),
            )
        val seen = mutableListOf<List<String>>()
        var eligible = true
        var flagEnabled = true
        val verifiedService =
            ChallengeService(
                store = store,
                clock = Clock.fixed(now, ZoneOffset.UTC),
                hiddenRewardsEnabled = { true },
                badgeEligibilityVerifier = { ids ->
                    seen += ids
                    eligible
                },
                badgeEligibilityVerificationEnabled = { flagEnabled },
            )

        val created = verifiedService.create(id, id, withBadges)
        assertThat(created.definition).isEqualTo(withBadges)
        assertThat(seen).containsExactly(listOf(badgeA, badgeB))

        `when`(delegate.challenge(id, forUpdate = true)).thenReturn(created.copy(challengeId = id))
        `when`(delegate.publish(id, now)).thenReturn(true)
        assertThat(verifiedService.publishDraft(id).status).isEqualTo(ChallengeStatus.PUBLISHED)
        assertThat(seen).containsExactly(listOf(badgeA, badgeB), listOf(badgeA, badgeB))

        eligible = false
        assertThatThrownBy { verifiedService.create(id, id, withBadges) }
            .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                assertThat(it.failure).isEqualTo(Failure.CHALLENGE_BADGE_REWARD_NOT_ELIGIBLE)
            }
        assertThatThrownBy { verifiedService.publishDraft(id) }
            .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                assertThat(it.failure).isEqualTo(Failure.CHALLENGE_BADGE_REWARD_NOT_ELIGIBLE)
            }

        flagEnabled = false
        val countBeforeDisabled = seen.size
        assertThatThrownBy { verifiedService.create(id, id, withBadges) }
            .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                assertThat(it.failure).isEqualTo(Failure.DEPENDENCY_UNAVAILABLE)
            }
        assertThatThrownBy { verifiedService.publishDraft(id) }
            .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                assertThat(it.failure).isEqualTo(Failure.DEPENDENCY_UNAVAILABLE)
            }
        assertThat(seen).hasSize(countBeforeDisabled)
        // Non-badge challenges remain allowed when the flag is off.
        assertThat(verifiedService.create(id, id, challenge(ChallengeStatus.DRAFT).definition).status)
            .isEqualTo(ChallengeStatus.DRAFT)
    }

    private fun challenge(status: ChallengeStatus): Challenge =
        Challenge(
            id,
            1,
            Definition(
                "Title",
                "",
                ChallengeType.COMPLETION,
                ParticipationMode.MANUAL,
                ProgressMode.MANUAL,
                Period(PeriodKind.ALWAYS, null, null),
                null,
                emptyList(),
            ),
            status,
            now,
            now,
        )
}
