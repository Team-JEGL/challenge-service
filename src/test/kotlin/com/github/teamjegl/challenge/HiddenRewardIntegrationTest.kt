package com.github.teamjegl.challenge

import com.github.teamjegl.challenge.TestPlatform.id
import com.github.teamjegl.challenge.TestPlatform.token
import com.github.teamjegl.challenge.application.ChallengeService
import com.github.teamjegl.challenge.application.SystemProgress
import com.github.teamjegl.challenge.domain.ChallengeType
import com.github.teamjegl.challenge.domain.Definition
import com.github.teamjegl.challenge.domain.ParticipationMode
import com.github.teamjegl.challenge.domain.Period
import com.github.teamjegl.challenge.domain.PeriodKind
import com.github.teamjegl.challenge.domain.ProgressMode
import com.github.teamjegl.challenge.domain.Reward
import com.github.teamjegl.challenge.domain.RewardKind
import com.networknt.schema.InputFormat
import com.networknt.schema.SchemaLocation
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.SpecificationVersion
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.core.env.ConfigurableEnvironment
import org.springframework.core.env.MapPropertySource
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.JsonNode
import tools.jackson.databind.ObjectMapper
import tools.jackson.databind.node.ObjectNode
import java.io.File
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class HiddenRewardIntegrationTest {
    @LocalServerPort
    private var port: Int = 0

    @Autowired
    private lateinit var service: ChallengeService

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var tx: TransactionTemplate

    @Autowired
    private lateinit var kafka: KafkaTemplate<String, String>

    @Autowired
    private lateinit var json: ObjectMapper

    @Autowired
    private lateinit var environment: ConfigurableEnvironment

    private val admin = token(ADMIN_USER, "challenge:manage", mfa = true)

    @Test
    fun `public detail and catalog cannot tell a hidden reward from no reward`() {
        // Each pair differs only by hidden rewards: [XP, hidden badge] vs [XP] and [hidden badge] vs [].
        val badges = List(2) { id().toString() }
        val pairs =
            listOf(
                published(listOf(XP, hiddenBadge(badges[0]))) to published(listOf(XP)),
                published(listOf(hiddenBadge(badges[1]))) to published(emptyList()),
            )
        val catalog = catalogPages()
        val items = catalog.flatMap { json.readTree(it).path("items") }.associateBy { it.path("challengeId").stringValue() }

        pairs.forEach { (hidden, plain) ->
            val (withHidden, without) = listOf(hidden, plain).map { request("GET", "/challenges/$it") }
            assertThat(listOf(withHidden, without).map { it.statusCode() }).containsOnly(200)
            assertThat(masked(withHidden.body())).isEqualTo(masked(without.body()))
            assertThat(stableHeaders(withHidden)).isEqualTo(stableHeaders(without))
            assertThat(withHidden.body()).doesNotContain("hidden").doesNotContain("BADGE")
            val (hiddenItem, plainItem) = listOf(hidden, plain).map { maskedItem(requireNotNull(items[it.toString()])) }
            assertThat(hiddenItem).isEqualTo(plainItem)
        }
        val allHidden = json.readTree(request("GET", "/challenges/${pairs.last().first}").body()).path("rewards")
        assertThat(allHidden.isArray && allHidden.isEmpty).isTrue()
        catalog.forEach { assertThat(it).doesNotContain("hidden").doesNotContain(badges[0]).doesNotContain(badges[1]) }
    }

    @Test
    fun `public reads keep the order of visible rewards for every token kind`() {
        val point = """{"kind":"POINT","amount":3}"""
        val challenge = published(listOf(XP, hiddenBadge(), point, """{"kind":"EXPERIENCE","amount":5,"hidden":true}"""))
        val callers = listOf(null, token(id()), admin, token(id(), "challenge:manage"))

        val responses = callers.map { request("GET", "/challenges/$challenge", it) }

        assertThat(responses.map { it.statusCode() }).containsOnly(200)
        assertThat(responses.map { it.body() }.distinct()).hasSize(1)
        assertThat(responses.map(::stableHeaders).distinct()).hasSize(1)
        assertThat(json.readTree(responses.first().body()).path("rewards").toString())
            .isEqualTo("""[{"kind":"EXPERIENCE","amount":7},{"kind":"POINT","amount":3}]""")
        val catalogs = callers.map { request("GET", "/challenges?size=100", it) }
        assertThat(catalogs.map(::stableHeaders).distinct()).hasSize(1)
    }

    @Test
    fun `missing drafts fail the same way whether or not they hide a reward`() {
        val hidden = created(listOf(hiddenBadge()))
        val plain = created(emptyList())

        val failures = listOf(hidden, plain).map { request("GET", "/challenges/$it") }

        assertThat(failures.map { it.statusCode() }).containsOnly(404)
        val problems = failures.map { (json.readTree(it.body()) as ObjectNode).apply { remove(listOf("instance", "traceId")) } }
        assertThat(problems.first()).isEqualTo(problems.last())
        assertThat(stableHeaders(failures.first())).isEqualTo(stableHeaders(failures.last()))
    }

    @Test
    fun `admin create and publish responses mark hidden rewards including replays`() {
        val key = id()
        val body = draft(listOf(XP, hiddenBadge()))

        val createdResponse = request("POST", "/challenges", admin, key, body)

        assertThat(createdResponse.statusCode()).isEqualTo(201)
        val rewards = json.readTree(createdResponse.body()).path("rewards")
        assertThat(rewards.toList().map { it.path("hidden").booleanValue() }).containsExactly(false, true)
        assertThat(rewards.path(1).path("badgeId").isString).isTrue()
        assertThat(request("POST", "/challenges", admin, key, body).body()).isEqualTo(createdResponse.body())
        val challenge = json.readTree(createdResponse.body()).path("challengeId").stringValue()
        val publication = request("POST", "/challenges/$challenge/publish", admin)
        assertThat(publication.statusCode()).isEqualTo(200)
        assertThat(json.readTree(publication.body()).path("rewards")).isEqualTo(rewards)
        assertThat(request("POST", "/challenges/$challenge/publish", admin).body()).isEqualTo(publication.body())
        assertThat(request("POST", "/challenges", token(id()), id(), body).statusCode()).isEqualTo(403)
    }

    @Test
    fun `hidden reward creation is rejected while the flag is off`() {
        withHiddenRewards(false) {
            val rejected = request("POST", "/challenges", admin, id(), draft(listOf(XP, hiddenBadge())))
            assertThat(rejected.statusCode()).isEqualTo(400)
            assertThat(json.readTree(rejected.body()).path("code").stringValue()).isEqualTo("VALIDATION_FAILED")
            assertThat(request("POST", "/challenges", admin, id(), draft(listOf(XP))).statusCode()).isEqualTo(201)
        }
    }

    @Test
    fun `a replay returns the stored response after the flag is turned off`() {
        val key = id()
        val body = draft(listOf(XP, hiddenBadge()))
        val createdResponse = request("POST", "/challenges", admin, key, body)
        assertThat(createdResponse.statusCode()).isEqualTo(201)

        withHiddenRewards(false) {
            val replay = request("POST", "/challenges", admin, key, body)
            assertThat(replay.statusCode()).isEqualTo(201)
            assertThat(replay.body()).isEqualTo(createdResponse.body())
            assertThat(request("POST", "/challenges", admin, id(), body).statusCode()).isEqualTo(400)
        }
    }

    @Test
    fun `a create key replays only the same definition`() {
        val key = id()
        val body = draft(listOf(XP, hiddenBadge()))
        val createdResponse = request("POST", "/challenges", admin, key, body)
        assertThat(createdResponse.statusCode()).isEqualTo(201)

        // Formatting and explicit nulls are not part of the request identity: the parsed definition is compared.
        val reformatted = body.replace(",", " , ").replace("\"rewards\"", "\"target\":null,\"rewards\"")
        val replay = request("POST", "/challenges", admin, key, reformatted)
        assertThat(replay.statusCode()).isEqualTo(201)
        assertThat(replay.body()).isEqualTo(createdResponse.body())
        listOf(draft(listOf(XP)), draft(listOf(XP, hiddenBadge())), body.replace("Hidden reward", "Other")).forEach {
            val conflict = request("POST", "/challenges", admin, key, it)
            assertThat(conflict.statusCode()).isEqualTo(422)
            assertThat(json.readTree(conflict.body()).path("code").stringValue()).isEqualTo("IDEMPOTENCY_KEY_MISMATCH")
        }
        assertThat(fingerprint(key)).isEqualTo("create")
    }

    @Test
    fun `a create replay survives a change in how the model is serialized`() {
        val key = id()
        val body = draft(listOf(XP, hiddenBadge()))
        val createdResponse = request("POST", "/challenges", admin, key, body)
        assertThat(createdResponse.statusCode()).isEqualTo(201)
        // Stand in for a response stored by another model or mapper version: drop every null field it wrote.
        val stripped =
            jdbc
                .sql("update idempotency_request set response = jsonb_strip_nulls(response) where user_id = ? and request_key = ?")
                .param(ADMIN_USER)
                .param(key)
                .update()
        assertThat(stripped).isEqualTo(1)
        assertThat(storedResponse(key)).doesNotContain("null")

        val replay = request("POST", "/challenges", admin, key, body)

        assertThat(replay.statusCode()).isEqualTo(201)
        assertThat(replay.body()).isEqualTo(createdResponse.body())
        val conflict = request("POST", "/challenges", admin, key, draft(listOf(XP)))
        assertThat(conflict.statusCode()).isEqualTo(422)
    }

    @Test
    fun `admin detail marks hidden rewards and reads drafts`() {
        val draftId = created(listOf(XP, hiddenBadge()))
        val publishedId = published(listOf(hiddenBadge(), XP))

        val draftResponse = request("GET", "/admin/challenges/$draftId", admin)
        val publishedResponse = request("GET", "/admin/challenges/$publishedId", admin)

        assertThat(draftResponse.statusCode()).isEqualTo(200)
        val draftJson = json.readTree(draftResponse.body())
        assertThat(draftJson.path("status").stringValue()).isEqualTo("DRAFT")
        assertThat(draftJson.path("rewards").toList().map { it.path("hidden").booleanValue() }).containsExactly(false, true)
        assertThat(
            draftJson
                .path("rewards")
                .path(1)
                .path("badgeId")
                .isString,
        ).isTrue()
        assertThat(publishedResponse.statusCode()).isEqualTo(200)
        assertThat(
            json
                .readTree(publishedResponse.body())
                .path("rewards")
                .toList()
                .map { it.path("hidden").booleanValue() },
        ).containsExactly(true, false)
        assertThat(request("GET", "/challenges/$draftId").statusCode()).isEqualTo(404)
        val public = request("GET", "/challenges/$publishedId")
        assertThat(public.body()).doesNotContain("hidden")
        val adminCache = publishedResponse.headers().allValues("Cache-Control").joinToString(",")
        assertThat(adminCache).contains("private").contains("no-store")
        assertThat(publishedResponse.headers().allValues("Vary").joinToString(",")).contains("Authorization")
        assertThat(public.headers().allValues("Cache-Control").joinToString(",")).doesNotContain("private")
        assertThat(public.headers().allValues("Cache-Control")).isNotEqualTo(publishedResponse.headers().allValues("Cache-Control"))
        val missing = request("GET", "/admin/challenges/${id()}", admin)
        assertThat(missing.statusCode()).isEqualTo(404)
        assertThat(missing.headers().allValues("Vary")).isEqualTo(publishedResponse.headers().allValues("Vary"))
    }

    @Test
    fun `admin detail rejects callers without manage scope and MFA the same way for any id`() {
        val existing = created(listOf(hiddenBadge()))
        val callers =
            mapOf(
                token(id()) to "AUTH_INSUFFICIENT_SCOPE",
                token(id(), "challenge:manage") to "AUTH_MFA_REQUIRED",
                token(id(), "challenge.participation:read", mfa = true) to "AUTH_INSUFFICIENT_SCOPE",
            )

        assertThat(listOf(existing, id()).map { request("GET", "/admin/challenges/$it").statusCode() }).containsOnly(401)
        callers.forEach { (jwt, code) ->
            val failures = listOf(existing, id()).map { request("GET", "/admin/challenges/$it", jwt) }
            assertThat(failures.map { it.statusCode() }).containsOnly(403)
            val problems = failures.map { (json.readTree(it.body()) as ObjectNode).apply { remove(listOf("instance", "traceId")) } }
            assertThat(problems.map { it.path("code").stringValue() }).containsOnly(code)
            assertThat(problems.first()).isEqualTo(problems.last())
            assertThat(failures.first().body()).doesNotContain("hidden").doesNotContain("BADGE")
        }
    }

    @Test
    fun `the reward limit counts hidden rewards`() {
        val hiddenXp = """{"kind":"EXPERIENCE","amount":1,"hidden":true}"""

        assertThat(request("POST", "/challenges", admin, id(), draft(List(20) { hiddenXp })).statusCode()).isEqualTo(201)
        assertThat(request("POST", "/challenges", admin, id(), draft(List(20) { hiddenXp } + XP)).statusCode()).isEqualTo(400)
    }

    @Test
    fun `completion event v1 carries hidden rewards without the hidden flag`() {
        val user = id()
        val badgeId = id().toString()
        val definition =
            Definition(
                "Event",
                "",
                ChallengeType.CUMULATIVE,
                ParticipationMode.AUTOMATIC,
                ProgressMode.SYSTEM_EVENT,
                Period(PeriodKind.ALWAYS, null, null),
                2,
                listOf(Reward(RewardKind.EXPERIENCE, amount = 7), Reward(RewardKind.BADGE, badgeId = badgeId, hidden = true)),
            )
        val challenge = service.create(user, id(), definition).challengeId
        assertThat(service.publish(challenge)).isTrue()
        service.progress(SystemProgress(id(), challenge, user, 2))
        val participation = service.enroll(challenge, user).participationId

        val event = TestPlatform.receiveCompletion(jdbc, tx, kafka, participation.toString())

        assertThat(event).doesNotContain("hidden")
        assertThat(
            json
                .readTree(event)
                .path("data")
                .path("rewards")
                .toString(),
        ).isEqualTo("""[{"kind":"EXPERIENCE","amount":7},{"kind":"BADGE","badgeId":"$badgeId"}]""")
        val errors = CONTRACTS.getSchema(SchemaLocation.of(EVENT_SCHEMA)).validate(event, InputFormat.JSON)
        assertThat(errors).isEmpty()
    }

    @Test
    fun `stored definitions without the hidden field read as visible rewards`() {
        val challenge = id()
        val badgeId = id().toString()
        val legacy =
            """
            {"title":"Legacy","description":"","type":"COMPLETION","participationMode":"MANUAL","progressMode":"MANUAL",
            "period":{"kind":"ALWAYS","startsAt":null,"endsAt":null},"target":null,
            "rewards":[{"kind":"EXPERIENCE","amount":7,"badgeId":null},{"kind":"BADGE","amount":null,"badgeId":"$badgeId"}]}
            """.trimIndent()
        val now = Instant.now().atOffset(ZoneOffset.UTC)
        jdbc
            .sql(
                """
                insert into challenge (id, version, definition, status, starts_at, created_at, updated_at)
                values (?, 1, ?::jsonb, 'PUBLISHED', null, ?, ?)
                """.trimIndent(),
            ).param(challenge)
            .param(legacy)
            .param(now)
            .param(now)
            .update()

        val rewards = json.readTree(request("GET", "/challenges/$challenge").body()).path("rewards")

        assertThat(rewards.toString()).isEqualTo("""[{"kind":"EXPERIENCE","amount":7},{"kind":"BADGE","badgeId":"$badgeId"}]""")
        assertThat(
            service
                .publicChallenge(challenge)
                .definition.rewards
                .map(Reward::hidden),
        ).containsExactly(false, false)
    }

    private fun withHiddenRewards(
        enabled: Boolean,
        block: () -> Unit,
    ) {
        val flag = MapPropertySource("hidden-reward-flag", mapOf("challenge.rewards.hidden-creation-enabled" to enabled.toString()))
        environment.propertySources.addFirst(flag)
        try {
            block()
        } finally {
            environment.propertySources.remove(flag.name)
        }
    }

    // Walks every catalog page so the assertions do not depend on how many challenges other tests created.
    private fun catalogPages(): List<String> {
        val pages = mutableListOf<String>()
        var page = 0
        do {
            val response = request("GET", "/challenges?size=100&page=$page")
            assertThat(response.statusCode()).isEqualTo(200)
            pages += response.body()
            val totalPages =
                json
                    .readTree(response.body())
                    .path("page")
                    .path("totalPages")
                    .asInt()
            page++
        } while (page < totalPages)
        return pages
    }

    private fun storedResponse(key: UUID): String =
        jdbc
            .sql("select response::text from idempotency_request where user_id = ? and request_key = ?")
            .param(ADMIN_USER)
            .param(key)
            .query(String::class.java)
            .single()

    private fun fingerprint(key: UUID): String =
        jdbc
            .sql("select fingerprint from idempotency_request where user_id = ? and request_key = ?")
            .param(ADMIN_USER)
            .param(key)
            .query(String::class.java)
            .single()

    private fun hiddenBadge(badgeId: String = id().toString()): String = """{"kind":"BADGE","badgeId":"$badgeId","hidden":true}"""

    private fun draft(rewards: List<String>): String =
        """
        {"title":"Hidden reward","description":"","type":"COMPLETION","participationMode":"MANUAL","progressMode":"MANUAL",
        "period":{"kind":"ALWAYS","startsAt":null,"endsAt":null},"rewards":[${rewards.joinToString(",")}]}
        """.trimIndent()

    private fun created(rewards: List<String>): UUID {
        val response = request("POST", "/challenges", admin, id(), draft(rewards))
        assertThat(response.statusCode()).isEqualTo(201)
        return UUID.fromString(json.readTree(response.body()).path("challengeId").stringValue())
    }

    private fun published(rewards: List<String>): UUID =
        created(rewards).also { assertThat(request("POST", "/challenges/$it/publish", admin).statusCode()).isEqualTo(200) }

    // Identifiers and timestamps legitimately differ between challenges; every other byte must match.
    private fun masked(body: String): String = VARYING_FIELDS.replace(body, "\"\$1\":\"*\"")

    private fun maskedItem(item: JsonNode): String =
        (item.deepCopy() as ObjectNode).apply { remove(listOf("challengeId", "createdAt", "updatedAt")) }.toString()

    private fun stableHeaders(response: HttpResponse<String>): Map<String, List<String>> =
        response.headers().map().filterKeys { it.lowercase() !in setOf("date", "content-length") }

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
        private const val EVENT_SCHEMA = "urn:team-jegl:contracts:challenge-service:event:challenge.participation.completed.v1"
        private val VARYING_FIELDS = Regex("\"(challengeId|createdAt|updatedAt)\":\"[^\"]*\"")
        private val client = HttpClient.newHttpClient()
        private val CONTRACTS =
            SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12) { registry ->
                registry.schemas(
                    mapOf(
                        "urn:team-jegl:contracts:platform-common:schema:cloudevent-envelope:1" to
                            File("contracts/events/cloudevent-envelope.schema.json").readText(),
                        EVENT_SCHEMA to File("contracts/events/challenge.participation.completed.v1.schema.json").readText(),
                    ),
                )
            }

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) = TestPlatform.register(registry)
    }
}
