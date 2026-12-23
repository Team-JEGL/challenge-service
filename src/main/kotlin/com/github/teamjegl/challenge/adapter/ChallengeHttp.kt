package com.github.teamjegl.challenge.adapter

import com.github.teamjegl.challenge.application.CatalogQuery
import com.github.teamjegl.challenge.application.ChallengeFailure
import com.github.teamjegl.challenge.application.ChallengeService
import com.github.teamjegl.challenge.application.Failure
import com.github.teamjegl.challenge.application.HistoryQuery
import com.github.teamjegl.challenge.domain.Challenge
import com.github.teamjegl.challenge.domain.ChallengeStatus
import com.github.teamjegl.challenge.domain.Completion
import com.github.teamjegl.challenge.domain.Definition
import com.github.teamjegl.challenge.domain.Participation
import com.github.teamjegl.challenge.domain.ParticipationStatus
import com.github.teamjegl.challenge.domain.Reward
import com.github.teamjegl.challenge.domain.isUuid7
import org.springframework.http.CacheControl
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import tools.jackson.databind.JsonNode
import java.net.URI
import java.time.Instant
import java.util.Base64
import java.util.UUID

@RestController
@RequestMapping("/api/v1")
class ChallengeHttp(
    private val service: ChallengeService,
) {
    @GetMapping("/challenges")
    fun list(
        @RequestParam(defaultValue = "PUBLISHED") status: ChallengeStatus,
        @RequestParam(defaultValue = "0") page: Int,
        @RequestParam(defaultValue = "20") size: Int,
        @RequestParam(defaultValue = "createdAt,desc") sort: String,
    ): Map<String, Any> {
        require(status != ChallengeStatus.DRAFT && page >= 0 && size in 1..100 && SORT.matches(sort))
        val (items, total) = service.catalog(CatalogQuery(status, page, size, sort))
        return mapOf(
            "items" to items.map(::publicChallengeJson),
            "page" to mapOf("number" to page, "size" to size, "totalElements" to total, "totalPages" to (total + size - 1) / size),
        )
    }

    @GetMapping("/challenges/{challengeId}")
    fun get(
        @PathVariable challengeId: String,
    ): Map<String, Any?> = publicChallengeJson(service.publicChallenge(parseId(challengeId)))

    @PostMapping("/challenges")
    fun create(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key") key: String,
        @RequestBody body: Definition,
    ): ResponseEntity<Map<String, Any?>> {
        val challenge = service.create(parseId(jwt.subject), parseId(key), body)
        return ResponseEntity.created(URI.create("/api/v1/challenges/${challenge.challengeId}")).body(adminChallengeJson(challenge))
    }

    // Admin reads mark hidden rewards and include drafts, so shared caches must never store them.
    @GetMapping("/admin/challenges/{challengeId}")
    fun adminGet(
        @PathVariable challengeId: String,
    ): ResponseEntity<Map<String, Any?>> =
        ResponseEntity
            .ok()
            .cacheControl(CacheControl.noStore().cachePrivate())
            .varyBy(HttpHeaders.AUTHORIZATION)
            .body(adminChallengeJson(service.adminChallenge(parseId(challengeId))))

    @PostMapping("/challenges/{challengeId}/participations")
    @ResponseStatus(HttpStatus.CREATED)
    fun join(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key") key: String,
        @PathVariable challengeId: String,
    ): Map<String, Any?> {
        val participation = service.join(parseId(jwt.subject), parseId(key), parseId(challengeId))
        return participationJson(participation, ParticipationStatus.ACTIVE)
    }

    @PostMapping("/challenges/{challengeId}/publish")
    fun publish(
        @PathVariable challengeId: String,
    ): Map<String, Any?> = adminChallengeJson(service.publishDraft(parseId(challengeId)))

    @PostMapping("/challenges/{challengeId}/progress")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    fun progress(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key") key: String,
        @PathVariable challengeId: String,
        @RequestBody body: JsonNode,
    ) {
        val user = body.path("userId")
        val increment = body.path("increment")
        require(user.isString && increment.isIntegralNumber && increment.canConvertToInt())
        service.submitProgress(parseId(jwt.subject), parseId(key), parseId(challengeId), parseId(user.stringValue()), increment.asInt())
    }

    @GetMapping("/participations")
    fun history(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) status: ParticipationStatus?,
        @RequestParam(required = false) cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ): Map<String, Any?> {
        require(limit in 1..100)
        val now = service.now()
        val query = HistoryQuery(parseId(jwt.subject), status, cursor?.let(::parseCursor), limit + 1, now)
        val results = service.history(query)
        val items = results.take(limit)
        val hasNext = results.size > limit
        return mapOf(
            "items" to items.map { (participation, challenge) -> participationJson(participation, participation.status(challenge, now)) },
            "hasNext" to hasNext,
            "nextCursor" to if (hasNext) encodeCursor(items.last().first.participationId) else null,
        )
    }

    @PostMapping("/participations/{participationId}/completions")
    @ResponseStatus(HttpStatus.CREATED)
    fun complete(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestHeader("Idempotency-Key") key: String,
        @PathVariable participationId: String,
    ): Map<String, Any> = completionJson(service.complete(parseId(jwt.subject), parseId(key), parseId(participationId)))

    private companion object {
        val SORT = Regex("(createdAt|startsAt),(asc|desc)")
    }
}

private fun parseId(value: String?): UUID {
    require(value != null && isUuid7(value))
    return UUID.fromString(value)
}

private fun encodeCursor(id: UUID): String = Base64.getUrlEncoder().withoutPadding().encodeToString(id.toString().toByteArray())

private fun parseCursor(value: String): UUID =
    try {
        require(value.length <= 512)
        parseId(Base64.getUrlDecoder().decode(value).decodeToString()).also { require(encodeCursor(it) == value) }
    } catch (_: IllegalArgumentException) {
        throw ChallengeFailure(Failure.PAGINATION_CURSOR_INVALID)
    }

// Public reads drop hidden rewards without a marker, so a hidden reward is indistinguishable from no reward.
private fun publicChallengeJson(challenge: Challenge): Map<String, Any?> =
    challengeJson(
        challenge,
        challenge.definition.rewards
            .filterNot(Reward::hidden)
            .map(::rewardJson),
    )

private fun adminChallengeJson(challenge: Challenge): Map<String, Any?> =
    challengeJson(challenge, challenge.definition.rewards.map { rewardJson(it) + ("hidden" to it.hidden) })

private fun challengeJson(
    challenge: Challenge,
    rewards: List<Map<String, Any>>,
): Map<String, Any?> {
    val definition = challenge.definition
    return mapOf(
        "challengeId" to challenge.challengeId,
        "version" to challenge.version,
        "title" to definition.title,
        "description" to definition.description,
        "type" to definition.type,
        "participationMode" to definition.participationMode,
        "progressMode" to definition.progressMode,
        "period" to
            mapOf(
                "kind" to definition.period.kind,
                "startsAt" to definition.period.startsAt.iso(),
                "endsAt" to definition.period.endsAt.iso(),
            ),
        "target" to definition.target,
        "recurrence" to null,
        "rewards" to rewards,
        "status" to challenge.status,
        "createdAt" to challenge.createdAt.toString(),
        "updatedAt" to challenge.updatedAt.toString(),
    )
}

private fun participationJson(
    participation: Participation,
    status: ParticipationStatus,
): Map<String, Any?> =
    mapOf(
        "participationId" to participation.participationId,
        "challengeId" to participation.challengeId,
        "userId" to participation.userId,
        "status" to status,
        "progress" to participation.progress,
        "completionCount" to participation.completionCount,
        "joinedAt" to participation.joinedAt.toString(),
        "lastCompletedAt" to participation.lastCompletedAt.iso(),
    )

private fun completionJson(completion: Completion): Map<String, Any> =
    mapOf(
        "completionId" to completion.completionId,
        "participationId" to completion.participationId,
        "completionSequence" to completion.completionSequence,
        "completedAt" to completion.completedAt.toString(),
    )

private fun Instant?.iso(): String? = this?.toString()
