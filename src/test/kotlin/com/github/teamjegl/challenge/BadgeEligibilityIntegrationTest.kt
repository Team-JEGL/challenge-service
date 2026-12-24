package com.github.teamjegl.challenge

import com.github.teamjegl.challenge.TestPlatform.id
import com.github.teamjegl.challenge.TestPlatform.respondEligibility
import com.github.teamjegl.challenge.TestPlatform.respondStatus
import com.github.teamjegl.challenge.TestPlatform.token
import com.github.teamjegl.challenge.TestPlatform.withRewardBehavior
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import tools.jackson.databind.ObjectMapper
import tools.jackson.databind.node.ObjectNode
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class BadgeEligibilityIntegrationTest {
    @LocalServerPort
    private var port: Int = 0

    @Autowired
    private lateinit var json: ObjectMapper

    @Autowired
    private lateinit var environment: ConfigurableEnvironment

    private val admin = token(ADMIN_USER, "challenge:manage", mfa = true)

    @Test
    fun `eligible badge passes create and publish while ineligible badge is rejected`() {
        val eligibleBadge = id().toString()
        val ineligibleBadge = id().toString()
        val key = id()

        withRewardBehavior({ badgeId, exchange ->
            respondEligibility(exchange, badgeId, badgeId == eligibleBadge)
        }) {
            val created = request("POST", "/challenges", admin, id(), draft(listOf(badge(eligibleBadge))))
            assertThat(created.statusCode()).isEqualTo(201)
            val challengeId = json.readTree(created.body()).path("challengeId").stringValue()
            assertThat(request("POST", "/challenges/$challengeId/publish", admin).statusCode()).isEqualTo(200)

            val rejected = request("POST", "/challenges", admin, key, draft(listOf(badge(ineligibleBadge))))
            assertThat(rejected.statusCode()).isEqualTo(409)
            assertThat(json.readTree(rejected.body()).path("code").stringValue()).isEqualTo("CHALLENGE_BADGE_REWARD_NOT_ELIGIBLE")
        }

        // Rejected creation must not persist the idempotency key; once eligible, the same key succeeds.
        val retry = request("POST", "/challenges", admin, key, draft(listOf(badge(ineligibleBadge))))
        assertThat(retry.statusCode()).isEqualTo(201)
    }

    @Test
    fun `ineligible rejection responses are indistinguishable regardless of badge reason or position`() {
        val eligibleBadge = id().toString()
        val hiddenBadgeId = id().toString()
        val inactiveBadgeId = id().toString()
        val unlaunchedBadgeId = id().toString()
        val missingBadgeId = id().toString()
        val ineligibleIds = setOf(hiddenBadgeId, inactiveBadgeId, unlaunchedBadgeId, missingBadgeId)

        val drafts =
            listOf(
                draft(listOf(badge(hiddenBadgeId))),
                draft(listOf(badge(inactiveBadgeId))),
                draft(listOf(badge(unlaunchedBadgeId))),
                draft(listOf(badge(missingBadgeId))),
                draft(listOf(badge(eligibleBadge), badge(hiddenBadgeId))),
                draft(listOf(badge(missingBadgeId), badge(eligibleBadge))),
            )

        withRewardBehavior({ badgeId, exchange ->
            respondEligibility(exchange, badgeId, badgeId !in ineligibleIds)
        }) {
            val createResponses = drafts.map { request("POST", "/challenges", admin, id(), it) }
            assertThat(createResponses.map { it.statusCode() }).containsOnly(409)
            val normalizedBodies = createResponses.map { normalizedProblem(it.body()) }
            assertThat(normalizedBodies.distinct()).hasSize(1)
            assertThat(normalizedBodies.first().path("code").stringValue()).isEqualTo("CHALLENGE_BADGE_REWARD_NOT_ELIGIBLE")
            assertThat(normalizedBodies.first().has("errors")).isFalse()
            assertThat(normalizedBodies.first().has("detail")).isFalse()
            assertThat(createResponses.map(::stableHeaders).distinct()).hasSize(1)
            createResponses.forEach { response ->
                ineligibleIds.forEach { badgeId -> assertThat(response.body()).doesNotContain(badgeId) }
                assertThat(response.body()).doesNotContain(eligibleBadge)
            }
        }

        // Same indistinguishability at publish time.
        val createdDraftIds =
            listOf(hiddenBadgeId, missingBadgeId).map { badgeId ->
                val created = request("POST", "/challenges", admin, id(), draft(listOf(badge(badgeId))))
                assertThat(created.statusCode()).isEqualTo(201)
                json.readTree(created.body()).path("challengeId").stringValue()
            }
        withRewardBehavior({ badgeId, exchange ->
            respondEligibility(exchange, badgeId, false)
        }) {
            val publishResponses = createdDraftIds.map { request("POST", "/challenges/$it/publish", admin) }
            assertThat(publishResponses.map { it.statusCode() }).containsOnly(409)
            assertThat(publishResponses.map { normalizedProblem(it.body()) }.distinct()).hasSize(1)
            assertThat(publishResponses.map(::stableHeaders).distinct()).hasSize(1)
        }
    }

    @Test
    fun `publish re-verifies badge eligibility and keeps draft unpublished until eligible`() {
        val badgeId = id().toString()
        val eligible = AtomicBoolean(true)

        withRewardBehavior({ requestedId, exchange ->
            respondEligibility(exchange, requestedId, eligible.get())
        }) {
            TestPlatform.clearRecordedCalls()
            val created = request("POST", "/challenges", admin, id(), draft(listOf(badge(badgeId))))
            assertThat(created.statusCode()).isEqualTo(201)
            val challengeId = json.readTree(created.body()).path("challengeId").stringValue()
            assertThat(TestPlatform.recordedRewardCalls()).containsExactly(badgeId)

            // Badge becomes ineligible before publish: publish must reject and keep DRAFT.
            eligible.set(false)
            val rejectedPublish = request("POST", "/challenges/$challengeId/publish", admin)
            assertThat(rejectedPublish.statusCode()).isEqualTo(409)
            assertThat(json.readTree(rejectedPublish.body()).path("code").stringValue()).isEqualTo("CHALLENGE_BADGE_REWARD_NOT_ELIGIBLE")
            assertThat(TestPlatform.recordedRewardCalls()).containsExactly(badgeId, badgeId)
            assertThat(request("GET", "/challenges/$challengeId").statusCode()).isEqualTo(404)

            // Badge becomes eligible again: publish succeeds.
            eligible.set(true)
            val published = request("POST", "/challenges/$challengeId/publish", admin)
            assertThat(published.statusCode()).isEqualTo(200)
            assertThat(json.readTree(published.body()).path("status").stringValue()).isEqualTo("PUBLISHED")
            assertThat(TestPlatform.recordedRewardCalls()).containsExactly(badgeId, badgeId, badgeId)

            // Already PUBLISHED retry returns 200 without re-verifying even if badge later changes.
            eligible.set(false)
            val replay = request("POST", "/challenges/$challengeId/publish", admin)
            assertThat(replay.statusCode()).isEqualTo(200)
            assertThat(TestPlatform.recordedRewardCalls()).containsExactly(badgeId, badgeId, badgeId)
        }
    }

    @Test
    fun `reward outages, timeouts, 401, and 403 fail closed on create and publish`() {
        val badgeId = id().toString()
        val created = request("POST", "/challenges", admin, id(), draft(listOf(badge(badgeId))))
        assertThat(created.statusCode()).isEqualTo(201)
        val draftId = json.readTree(created.body()).path("challengeId").stringValue()

        val failureModes =
            listOf(
                { _: String, ex: com.sun.net.httpserver.HttpExchange -> respondStatus(ex, 500) },
                { _: String, ex: com.sun.net.httpserver.HttpExchange -> respondStatus(ex, 503) },
                { _: String, ex: com.sun.net.httpserver.HttpExchange -> respondStatus(ex, 401) },
                { _: String, ex: com.sun.net.httpserver.HttpExchange -> respondStatus(ex, 403) },
                { id: String, ex: com.sun.net.httpserver.HttpExchange ->
                    Thread.sleep(1_000)
                    respondEligibility(ex, id, true)
                },
            )

        failureModes.forEach { failureMode ->
            withRewardBehavior(failureMode) {
                val createFailure = request("POST", "/challenges", admin, id(), draft(listOf(badge(badgeId))))
                assertThat(createFailure.statusCode()).isEqualTo(503)
                assertThat(json.readTree(createFailure.body()).path("code").stringValue()).isEqualTo("DEPENDENCY_UNAVAILABLE")

                val publishFailure = request("POST", "/challenges/$draftId/publish", admin)
                assertThat(publishFailure.statusCode()).isEqualTo(503)
                assertThat(json.readTree(publishFailure.body()).path("code").stringValue()).isEqualTo("DEPENDENCY_UNAVAILABLE")
                assertThat(request("GET", "/challenges/$draftId").statusCode()).isEqualTo(404)
            }
        }
    }

    @Test
    fun `hidden reward entries are also verified and keep existing public hiding behavior`() {
        val ineligibleHiddenBadge = id().toString()
        val eligibleHiddenBadge = id().toString()

        withRewardBehavior({ badgeId, exchange ->
            respondEligibility(exchange, badgeId, badgeId == eligibleHiddenBadge)
        }) {
            val rejected = request("POST", "/challenges", admin, id(), draft(listOf(badge(ineligibleHiddenBadge, hidden = true))))
            assertThat(rejected.statusCode()).isEqualTo(409)
            assertThat(json.readTree(rejected.body()).path("code").stringValue()).isEqualTo("CHALLENGE_BADGE_REWARD_NOT_ELIGIBLE")

            val created = request("POST", "/challenges", admin, id(), draft(listOf(XP, badge(eligibleHiddenBadge, hidden = true))))
            assertThat(created.statusCode()).isEqualTo(201)
            val challengeId = json.readTree(created.body()).path("challengeId").stringValue()
            val published = request("POST", "/challenges/$challengeId/publish", admin)
            assertThat(published.statusCode()).isEqualTo(200)
            assertThat(
                json
                    .readTree(published.body())
                    .path("rewards")
                    .toList()
                    .map { it.path("hidden").booleanValue() },
            ).containsExactly(false, true)

            val publicDetail = request("GET", "/challenges/$challengeId")
            assertThat(publicDetail.statusCode()).isEqualTo(200)
            assertThat(publicDetail.body()).doesNotContain("hidden").doesNotContain(eligibleHiddenBadge)
            assertThat(json.readTree(publicDetail.body()).path("rewards").toString())
                .isEqualTo("""[{"kind":"EXPERIENCE","amount":7}]""")
        }
    }

    @Test
    fun `when verification flag is off, badge rewards fail closed without calling reward while non-badge challenges pass`() {
        val badgeId = id().toString()
        val createKey = id()
        val badgeDraftBody = draft(listOf(badge(badgeId)))
        val createdBeforeOff = request("POST", "/challenges", admin, createKey, badgeDraftBody)
        assertThat(createdBeforeOff.statusCode()).isEqualTo(201)
        val existingDraftId = json.readTree(createdBeforeOff.body()).path("challengeId").stringValue()

        withBadgeEligibilityEnabled(false) {
            TestPlatform.clearRecordedCalls()

            // Non-badge challenges succeed without calling reward-service.
            val xpCreated = request("POST", "/challenges", admin, id(), draft(listOf(XP)))
            assertThat(xpCreated.statusCode()).isEqualTo(201)
            val xpId = json.readTree(xpCreated.body()).path("challengeId").stringValue()
            assertThat(request("POST", "/challenges/$xpId/publish", admin).statusCode()).isEqualTo(200)

            // New badge challenge creation & publish conservatively fail closed without calling reward-service.
            val rejectedCreate = request("POST", "/challenges", admin, id(), badgeDraftBody)
            assertThat(rejectedCreate.statusCode()).isEqualTo(503)
            assertThat(json.readTree(rejectedCreate.body()).path("code").stringValue()).isEqualTo("DEPENDENCY_UNAVAILABLE")

            val rejectedHiddenBadge = request("POST", "/challenges", admin, id(), draft(listOf(badge(badgeId, hidden = true))))
            assertThat(rejectedHiddenBadge.statusCode()).isEqualTo(503)
            assertThat(json.readTree(rejectedHiddenBadge.body()).path("code").stringValue()).isEqualTo("DEPENDENCY_UNAVAILABLE")

            val rejectedPublish = request("POST", "/challenges/$existingDraftId/publish", admin)
            assertThat(rejectedPublish.statusCode()).isEqualTo(503)
            assertThat(json.readTree(rejectedPublish.body()).path("code").stringValue()).isEqualTo("DEPENDENCY_UNAVAILABLE")

            // Idempotent replay of an already-created challenge still returns the stored response.
            val replay = request("POST", "/challenges", admin, createKey, badgeDraftBody)
            assertThat(replay.statusCode()).isEqualTo(201)
            assertThat(replay.body()).isEqualTo(createdBeforeOff.body())

            assertThat(TestPlatform.recordedRewardCalls()).isEmpty()
        }
    }

    private fun withBadgeEligibilityEnabled(
        enabled: Boolean,
        block: () -> Unit,
    ) {
        val flag =
            MapPropertySource(
                "badge-eligibility-flag",
                mapOf("challenge.rewards.badge-eligibility.enabled" to enabled.toString()),
            )
        environment.propertySources.addFirst(flag)
        try {
            block()
        } finally {
            environment.propertySources.remove(flag.name)
        }
    }

    private fun normalizedProblem(body: String): ObjectNode =
        (json.readTree(body) as ObjectNode).apply { remove(listOf("instance", "traceId")) }

    private fun stableHeaders(response: HttpResponse<String>): Map<String, List<String>> =
        response.headers().map().filterKeys { it.lowercase() !in setOf("date", "content-length") }

    private fun badge(
        badgeId: String,
        hidden: Boolean = false,
    ): String =
        if (hidden) {
            """{"kind":"BADGE","badgeId":"$badgeId","hidden":true}"""
        } else {
            """{"kind":"BADGE","badgeId":"$badgeId"}"""
        }

    private fun draft(rewards: List<String>): String =
        """
        {"title":"Badge eligibility","description":"","type":"COMPLETION","participationMode":"MANUAL","progressMode":"MANUAL",
        "period":{"kind":"ALWAYS","startsAt":null,"endsAt":null},"rewards":[${rewards.joinToString(",")}]}
        """.trimIndent()

    private fun request(
        method: String,
        path: String,
        jwt: String? = null,
        key: UUID? = null,
        body: String? = null,
    ): HttpResponse<String> {
        val builder = HttpRequest.newBuilder(URI.create("http://localhost:$port/api/v1$path")).timeout(Duration.ofSeconds(10))
        jwt?.let { builder.header("Authorization", "Bearer $it") }
        key?.let { builder.header("Idempotency-Key", it.toString()) }
        body?.let { builder.header("Content-Type", "application/json") }
        val publisher = body?.let(HttpRequest.BodyPublishers::ofString) ?: HttpRequest.BodyPublishers.noBody()
        return client.send(builder.method(method, publisher).build(), HttpResponse.BodyHandlers.ofString())
    }

    companion object {
        private val ADMIN_USER = id()
        private const val XP = """{"kind":"EXPERIENCE","amount":7}"""
        private val client = HttpClient.newHttpClient()

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) = TestPlatform.register(registry)
    }
}
