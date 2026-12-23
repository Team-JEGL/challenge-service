package com.github.teamjegl.challenge.domain

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.time.Instant

class ChallengeTest {
    private val now = Instant.parse("2026-11-28T10:00:00Z")

    @Test
    fun `limited period includes start and excludes end`() {
        val period = Period(PeriodKind.LIMITED, now, now.plusSeconds(60))

        assertThat(period.contains(now.minusSeconds(1))).isFalse()
        assertThat(period.contains(now)).isTrue()
        assertThat(period.contains(now.plusSeconds(60))).isFalse()
        assertThat(Period(PeriodKind.ALWAYS, null, null).contains(now)).isTrue()
    }

    @Test
    fun `definition validates type and settings`() {
        val draft =
            Definition(
                "Title",
                "",
                ChallengeType.COMPLETION,
                ParticipationMode.MANUAL,
                ProgressMode.MANUAL,
                Period(PeriodKind.ALWAYS, null, null),
                null,
                emptyList(),
            )

        draft.validate()
        draft.copy(type = ChallengeType.CUMULATIVE, progressMode = ProgressMode.SYSTEM_EVENT, target = 2).validate()
        assertThatThrownBy { draft.copy(type = ChallengeType.RECURRING).validate() }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { draft.copy(target = 2).validate() }.isInstanceOf(IllegalArgumentException::class.java)
        val hidden = Reward(RewardKind.EXPERIENCE, amount = 1, hidden = true)
        draft.copy(rewards = List(20) { hidden }).validate()
        assertThatThrownBy { draft.copy(rewards = List(20) { hidden } + hidden.copy(hidden = false)).validate() }
            .isInstanceOf(IllegalArgumentException::class.java)
    }
}
