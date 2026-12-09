package com.github.teamjegl.challenge.application

import com.github.teamjegl.challenge.domain.Challenge
import com.github.teamjegl.challenge.domain.ChallengeStatus
import com.github.teamjegl.challenge.domain.ChallengeType
import com.github.teamjegl.challenge.domain.Definition
import com.github.teamjegl.challenge.domain.ParticipationMode
import com.github.teamjegl.challenge.domain.Period
import com.github.teamjegl.challenge.domain.PeriodKind
import com.github.teamjegl.challenge.domain.ProgressMode
import com.github.teamjegl.challenge.domain.uuid7
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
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
        `when`(delegate.publish(id, now)).thenReturn(true, false)
        `when`(delegate.challenge(id)).thenReturn(published)

        assertThat(service.publishDraft(id)).isEqualTo(published)
        assertThat(service.publishDraft(id)).isEqualTo(published)
    }

    @Test
    fun `publication rejects a closed definition`() {
        `when`(delegate.challenge(id)).thenReturn(challenge(ChallengeStatus.CLOSED))

        assertThatThrownBy { service.publishDraft(id) }.isInstanceOfSatisfying(ChallengeFailure::class.java) {
            assertThat(it.failure).isEqualTo(Failure.CHALLENGE_NOT_OPEN)
        }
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
