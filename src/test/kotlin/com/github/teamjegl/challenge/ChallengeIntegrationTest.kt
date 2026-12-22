package com.github.teamjegl.challenge

import com.github.teamjegl.challenge.adapter.COMPLETION_TOPIC
import com.github.teamjegl.challenge.adapter.CompletionRelay
import com.github.teamjegl.challenge.application.ChallengeFailure
import com.github.teamjegl.challenge.application.ChallengeService
import com.github.teamjegl.challenge.application.Failure
import com.github.teamjegl.challenge.application.SystemProgress
import com.github.teamjegl.challenge.domain.ChallengeType
import com.github.teamjegl.challenge.domain.Definition
import com.github.teamjegl.challenge.domain.ParticipationMode
import com.github.teamjegl.challenge.domain.Period
import com.github.teamjegl.challenge.domain.PeriodKind
import com.github.teamjegl.challenge.domain.ProgressMode
import com.github.teamjegl.challenge.domain.Reward
import com.github.teamjegl.challenge.domain.RewardKind
import com.github.teamjegl.challenge.domain.uuid7
import com.nimbusds.jose.JOSEObjectType
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.JWSObject
import com.nimbusds.jose.Payload
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jwt.JWTClaimsSet
import com.sun.net.httpserver.HttpServer
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.context.ApplicationContext
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import org.springframework.web.filter.FormContentFilter
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import tools.jackson.databind.JsonNode
import tools.jackson.databind.ObjectMapper
import java.net.InetSocketAddress
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.util.Date
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ChallengeIntegrationTest {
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
    private lateinit var context: ApplicationContext

    @Test
    fun `MVC form content filter is disabled`() {
        assertThat(context.getBeansOfType(FormContentFilter::class.java)).isEmpty()
    }

    @Test
    fun `unauthenticated form PUT is rejected`() {
        val request =
            HttpRequest
                .newBuilder(URI.create("http://localhost:$port/api/v1/challenges"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .PUT(HttpRequest.BodyPublishers.ofString("value=" + "a".repeat(64 * 1024)))
                .build()

        val response = client.send(request, HttpResponse.BodyHandlers.discarding())

        assertThat(response.statusCode()).isEqualTo(401)
    }

    @Test
    fun `recurring challenge creation is rejected while its policy is pending`() {
        val body =
            """
            {
              "title":"Recurring","description":"","type":"RECURRING","participationMode":"MANUAL",
              "progressMode":"MANUAL","period":{"kind":"ALWAYS","startsAt":null,"endsAt":null},
              "recurrence":{"resetLocalTime":"05:00","timeZone":"Asia/Seoul"},"rewards":[]
            }
            """.trimIndent()
        val response = request("POST", "/challenges", token(id(), "challenge:manage", mfa = true), id(), body)
        assertThat(response.statusCode()).isEqualTo(400)
        assertThat(response.body()).contains("VALIDATION_FAILED")
    }

    @Test
    fun `manual cumulative challenge creation is rejected`() {
        val body =
            """
            {
              "title":"Cumulative","description":"","type":"CUMULATIVE","participationMode":"MANUAL",
              "progressMode":"MANUAL","period":{"kind":"ALWAYS","startsAt":null,"endsAt":null},"target":2,"rewards":[]
            }
            """.trimIndent()
        val response = request("POST", "/challenges", token(id(), "challenge:manage", mfa = true), id(), body)
        assertThat(response.statusCode()).isEqualTo(400)
        assertThat(response.body()).contains("VALIDATION_FAILED")
    }

    @Test
    fun `public catalog hides drafts and authenticated completion is idempotent and owned`() {
        val user = id()
        val userToken = token(user)
        val createKey = id()
        val draft =
            """
            {
              "title":"HTTP test","description":"","type":"COMPLETION","participationMode":"MANUAL",
              "progressMode":"MANUAL","period":{"kind":"ALWAYS","startsAt":null,"endsAt":null},"rewards":[]
            }
            """.trimIndent()
        val admin = token(user, "challenge:manage", mfa = true)
        val created = request("POST", "/challenges", admin, createKey, draft)
        assertThat(created.statusCode()).isEqualTo(201)
        assertThat(request("POST", "/challenges", admin, createKey, draft).body()).isEqualTo(created.body())
        val challenge = json.readTree(created.body()).path("challengeId").asText()
        assertThat(request("GET", "/challenges/$challenge").statusCode()).isEqualTo(404)
        assertThat(request("POST", "/challenges", admin, createKey, draft.replace("HTTP test", "Changed")).statusCode()).isEqualTo(422)
        val publishPath = "/challenges/$challenge/publish"
        assertThat(request("POST", publishPath).statusCode()).isEqualTo(401)
        assertThat(request("POST", publishPath, userToken).statusCode()).isEqualTo(403)
        assertThat(request("POST", publishPath, token(user, "challenge:manage")).body()).contains("AUTH_MFA_REQUIRED")
        assertThat(request("POST", "/challenges/${id()}/publish", admin).statusCode()).isEqualTo(404)
        val published = request("POST", publishPath, admin)
        assertThat(published.statusCode()).isEqualTo(200)
        assertThat(json.readTree(published.body()).path("status").asText()).isEqualTo("PUBLISHED")
        assertThat(request("POST", publishPath, admin).body()).isEqualTo(published.body())
        assertThat(request("GET", "/challenges/$challenge").statusCode()).isEqualTo(200)
        assertThat(request("GET", "/challenges?sort=startsAt,asc").statusCode()).isEqualTo(200)
        assertThat(request("GET", "/challenges?status=DRAFT").statusCode()).isEqualTo(400)

        val joined = request("POST", "/challenges/$challenge/participations", userToken, id())
        assertThat(joined.statusCode()).isEqualTo(201)
        val participation = json.readTree(joined.body()).path("participationId").asText()
        val path = "/participations/$participation/completions"
        assertThat(request("POST", path, token(id()), id()).statusCode()).isEqualTo(404)
        val completionKey = id()
        val completion = request("POST", path, userToken, completionKey)
        assertThat(completion.statusCode()).isEqualTo(201)
        assertThat(request("POST", path, userToken, completionKey).body()).isEqualTo(completion.body())
        assertThat(request("POST", path, userToken, id()).statusCode()).isEqualTo(409)
        val history = request("GET", "/participations?status=COMPLETED", userToken)
        assertThat(history.statusCode()).isEqualTo(200)
        assertThat(json.readTree(history.body()).path("items").size()).isEqualTo(1)
    }

    @Test
    fun `HTTP publication rejects an expired draft and preserves its status`() {
        val actor = id()
        val admin = token(actor, "challenge:manage", mfa = true)
        val period = Period(PeriodKind.LIMITED, Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2020-02-01T00:00:00Z"))
        val challenge = service.create(actor, id(), cumulative().copy(period = period)).challengeId

        val response = request("POST", "/challenges/$challenge/publish", admin)

        assertThat(response.statusCode()).isEqualTo(409)
        assertThat(json.readTree(response.body()).path("code").stringValue()).isEqualTo("CHALLENGE_DRAFT_EXPIRED")
        assertThat(request("GET", "/challenges/$challenge").statusCode()).isEqualTo(404)
    }

    @Test
    fun `HTTP lifecycle publishes and advances a joined challenge through reward outbox once`() {
        val actor = id()
        val admin = token(actor, "challenge:manage", mfa = true)
        val user = id()
        val userToken = token(user)
        val definition = cumulative().copy(participationMode = ParticipationMode.MANUAL)
        val created = request("POST", "/challenges", admin, id(), json.writeValueAsString(definition))
        assertThat(created.statusCode()).isEqualTo(201)
        val challenge = json.readTree(created.body()).path("challengeId").asText()
        val progressPath = "/challenges/$challenge/progress"
        val progressBody = """{"userId":"$user","increment":1}"""
        val firstKey = id()

        assertThat(request("POST", progressPath, admin, firstKey, progressBody).statusCode()).isEqualTo(404)
        assertThat(request("POST", "/challenges/$challenge/publish", admin).statusCode()).isEqualTo(200)
        assertThat(request("POST", progressPath, userToken, firstKey, progressBody).statusCode()).isEqualTo(403)
        assertThat(request("POST", progressPath, admin, body = progressBody).statusCode()).isEqualTo(400)
        assertThat(request("POST", progressPath, admin, firstKey, progressBody.replace(":1", ":1.5")).statusCode()).isEqualTo(400)
        assertThat(request("POST", progressPath, admin, firstKey, progressBody).statusCode()).isEqualTo(404)
        val joined = request("POST", "/challenges/$challenge/participations", userToken, id())
        assertThat(joined.statusCode()).isEqualTo(201)
        val participation = UUID.fromString(json.readTree(joined.body()).path("participationId").asText())

        assertThat(request("POST", progressPath, admin, firstKey, progressBody).statusCode()).isEqualTo(204)
        assertThat(request("POST", progressPath, admin, firstKey, progressBody).statusCode()).isEqualTo(204)
        assertThat(request("POST", progressPath, admin, firstKey, progressBody.replace(":1", ":2")).statusCode()).isEqualTo(422)
        val history = json.readTree(request("GET", "/participations", userToken).body()).path("items").path(0)
        assertThat(history.path("progress").path("current").asInt()).isEqualTo(1)
        assertThat(history.path("status").asText()).isEqualTo("ACTIVE")
        assertThat(count("completion", participation)).isZero()

        val finalKey = id()
        assertThat(request("POST", progressPath, admin, finalKey, progressBody).statusCode()).isEqualTo(204)
        assertThat(request("POST", progressPath, admin, finalKey, progressBody).statusCode()).isEqualTo(204)
        assertThat(request("POST", progressPath, admin, id(), progressBody).statusCode()).isEqualTo(204)
        val completed = json.readTree(request("GET", "/participations", userToken).body()).path("items").path(0)
        assertThat(completed.path("status").asText()).isEqualTo("COMPLETED")
        assertThat(completed.path("progress").path("current").asInt()).isEqualTo(2)
        assertThat(count("completion", participation)).isEqualTo(1L)
        assertThat(count("completion_outbox", participation)).isEqualTo(1L)
        val event = receiveCompletion(participation.toString())
        assertThat(event.path("type").asText()).isEqualTo("challenge.participation.completed.v1")
        val reward = event.path("data").path("rewards").path(0)
        assertThat(reward.path("amount").asInt()).isEqualTo(7)
    }

    @Test
    fun `concurrent HTTP progress with different keys writes one completion and outbox row`() {
        val user = id()
        val challenge = published(user, cumulative())
        val participation = service.enroll(challenge, user).participationId
        val admin = token(id(), "challenge:manage", mfa = true)
        val path = "/challenges/$challenge/progress"
        val body = """{"userId":"$user","increment":2}"""
        val pool = Executors.newFixedThreadPool(2)
        try {
            val (first, second) =
                tx.execute {
                    lockParticipation(participation)
                    val first = pool.submit(Callable { request("POST", path, admin, id(), body) })
                    val second = pool.submit(Callable { request("POST", path, admin, id(), body) })
                    awaitParticipationWaiters(2)
                    first to second
                }

            assertThat(first.get(10, TimeUnit.SECONDS).statusCode()).isEqualTo(204)
            assertThat(second.get(10, TimeUnit.SECONDS).statusCode()).isEqualTo(204)
            assertThat(count("completion", participation)).isEqualTo(1L)
            assertThat(count("completion_outbox", participation)).isEqualTo(1L)
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun `concurrent HTTP progress with the same key rejects the request while the first is in progress`() {
        val user = id()
        val challenge = published(user, cumulative())
        val participation = service.enroll(challenge, user).participationId
        val admin = token(id(), "challenge:manage", mfa = true)
        val path = "/challenges/$challenge/progress"
        val body = """{"userId":"$user","increment":2}"""
        val key = id()
        val pool = Executors.newSingleThreadExecutor()
        try {
            val first =
                tx.execute {
                    lockParticipation(participation)
                    val first = pool.submit(Callable { request("POST", path, admin, key, body) })
                    // The first request acquires its idempotency lock before trying to lock the participation.
                    awaitParticipationWaiters(1)
                    val duplicate = request("POST", path, admin, key, body)
                    assertThat(duplicate.statusCode()).isEqualTo(409)
                    assertThat(json.readTree(duplicate.body()).path("code").stringValue()).isEqualTo("IDEMPOTENCY_REQUEST_IN_PROGRESS")
                    first
                }

            assertThat(first.get(10, TimeUnit.SECONDS).statusCode()).isEqualTo(204)
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun `HTTP progress includes the badge reward in the Kafka completion event`() {
        val user = id()
        val badgeId = id().toString()
        val challenge = published(user, cumulative().copy(rewards = listOf(Reward(RewardKind.BADGE, badgeId = badgeId))))
        val participation = service.enroll(challenge, user).participationId
        val admin = token(id(), "challenge:manage", mfa = true)

        val response = request("POST", "/challenges/$challenge/progress", admin, id(), """{"userId":"$user","increment":2}""")

        assertThat(response.statusCode()).isEqualTo(204)
        val rewards = receiveCompletion(participation.toString()).path("data").path("rewards")
        assertThat(rewards.isArray).isTrue()
        assertThat(rewards.size()).isEqualTo(1)
        assertThat(rewards.path(0).path("kind").stringValue()).isEqualTo("BADGE")
        assertThat(rewards.path(0).path("badgeId").stringValue()).isEqualTo(badgeId)
    }

    @Test
    fun `participation join completion and history responses do not reveal badge rewards of the challenge`() {
        val user = id()
        val access = token(user)
        val badgeId = id().toString()
        val manual =
            cumulative().copy(
                type = ChallengeType.COMPLETION,
                participationMode = ParticipationMode.MANUAL,
                progressMode = ProgressMode.MANUAL,
                target = null,
            )
        val withBadge = published(user, manual.copy(rewards = manual.rewards + Reward(RewardKind.BADGE, badgeId = badgeId)))
        val withoutBadge = published(user, manual)

        val joins = listOf(withBadge, withoutBadge).map { request("POST", "/challenges/$it/participations", access, id()) }
        assertThat(joins.map { it.statusCode() }).containsOnly(201)
        val joinBodies = joins.map { json.readTree(it.body()) }
        val completions =
            joinBodies.map { joined ->
                request("POST", "/participations/${joined.path("participationId").asText()}/completions", access, id())
            }
        assertThat(completions.map { it.statusCode() }).containsOnly(201)
        val completionBodies = completions.map { json.readTree(it.body()) }
        val history = request("GET", "/participations", access)
        assertThat(history.statusCode()).isEqualTo(200)
        val items = json.readTree(history.body()).path("items").associateBy { it.path("challengeId").asText() }

        val historyBodies = listOf(withBadge, withoutBadge).map { requireNotNull(items[it.toString()]) }
        assertThat(masked(joinBodies.first())).isEqualTo(masked(joinBodies.last()))
        assertThat(masked(completionBodies.first(), VARYING_COMPLETION_FIELDS))
            .isEqualTo(masked(completionBodies.last(), VARYING_COMPLETION_FIELDS))
        assertThat(masked(historyBodies.first())).isEqualTo(masked(historyBodies.last()))
        assertThat(joins.map { it.body() } + completions.map { it.body() } + history.body()).allSatisfy { body ->
            assertThat(body).doesNotContain(badgeId).doesNotContainIgnoringCase("reward").doesNotContainIgnoringCase("badge")
        }

        val publicRewards = json.readTree(request("GET", "/challenges/$withoutBadge").body()).path("rewards")
        assertThat(publicRewards.size()).isEqualTo(1)
        assertThat(publicRewards.path(0).path("kind").stringValue()).isEqualTo("EXPERIENCE")
        assertThat(publicRewards.path(0).path("amount").asInt()).isEqualTo(7)
    }

    private fun masked(
        node: JsonNode,
        varying: Set<String> = VARYING_PARTICIPATION_FIELDS,
    ): Map<String, String> =
        node.propertyNames().associateWith { name ->
            if (name in varying) "<varies>" else node.path(name).toString()
        }

    @Test
    fun `signed mock issuer tokens enforce audience issuer expiry scope and MFA`() {
        val user = id()
        val invalid =
            listOf(
                token(user, audience = listOf("another-service")),
                token(user, issuer = "https://untrusted.invalid"),
                token(user, active = false),
                token(user, audience = "challenge-service"),
            )
        assertThat(request("GET", "/participations").statusCode()).isEqualTo(401)
        invalid.forEach { jwt ->
            val response = request("GET", "/participations", jwt)
            assertThat(response.statusCode()).isEqualTo(401)
            assertThat(response.headers().firstValue("WWW-Authenticate")).hasValueSatisfying {
                assertThat(it).startsWith("Bearer")
            }
        }
        val scope = request("GET", "/participations", token(user, "unrelated:read"))
        assertThat(scope.statusCode()).isEqualTo(403)
        assertThat(scope.body()).contains("AUTH_INSUFFICIENT_SCOPE")
        val missingMfa = request("POST", "/challenges", token(user, "challenge:manage"), id(), "{}")
        assertThat(missingMfa.statusCode()).isEqualTo(403)
        assertThat(missingMfa.body()).contains("AUTH_MFA_REQUIRED")
    }

    @Test
    fun `automatic cumulative progress consumes each system event once and relays the reward snapshot`() {
        val user = id()
        val challenge = published(user, cumulative())
        val first = SystemProgress(id(), challenge, user, 1)
        service.progress(first)
        service.progress(first)
        val participation = service.enroll(challenge, user)
        assertThat(participation.progress?.current).isEqualTo(1)
        assertThatThrownBy { service.complete(user, id(), participation.participationId) }
            .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                assertThat(it.failure).isEqualTo(Failure.CHALLENGE_COMPLETION_NOT_ALLOWED)
            }
        val last = first.copy(eventId = id(), increment = Int.MAX_VALUE)
        service.progress(last)
        service.progress(last)
        assertThat(service.enroll(challenge, user).completionCount).isEqualTo(1)
        assertThat(count("completion", participation.participationId)).isEqualTo(1L)
        assertThat(count("completion_outbox", participation.participationId)).isEqualTo(1L)

        val envelope = receiveCompletion(participation.participationId.toString())
        val data = envelope.path("data")
        assertThat(envelope.path("specversion").asText()).isEqualTo("1.0")
        assertThat(envelope.path("partitionkey").asText()).isEqualTo(participation.participationId.toString())
        assertThat(envelope.path("causationid").asText()).isEqualTo(last.eventId.toString())
        assertThat(
            data
                .path("rewards")
                .path(0)
                .path("amount")
                .asInt(),
        ).isEqualTo(7)
    }

    private fun receiveCompletion(key: String): JsonNode =
        KafkaConsumer<String, String>(
            mapOf(
                "bootstrap.servers" to broker.bootstrapServers,
                "group.id" to id().toString(),
                "auto.offset.reset" to "earliest",
            ),
            StringDeserializer(),
            StringDeserializer(),
        ).use { consumer ->
            consumer.subscribe(listOf(COMPLETION_TOPIC))
            val relay = CompletionRelay(jdbc, tx, kafka)
            repeat(10) { relay.sendNext() }
            val deadline = Instant.now().plusSeconds(20)
            var matching = emptyList<String>()
            while (matching.isEmpty() && Instant.now() < deadline) {
                matching =
                    consumer.poll(Duration.ofMillis(500)).filter { it.key() == key }.map {
                        assertThat(
                            it
                                .headers()
                                .lastHeader("content-type")
                                .value()
                                .decodeToString(),
                        ).startsWith("application/cloudevents+json")
                        it.value()
                    }
            }
            assertThat(matching).hasSize(1)
            json.readTree(matching.single())
        }

    @Test
    fun `concurrent manual completion writes exactly one completion and outbox row`() {
        val user = id()
        val definition =
            cumulative().copy(
                type = ChallengeType.COMPLETION,
                participationMode = ParticipationMode.MANUAL,
                progressMode = ProgressMode.MANUAL,
                target = null,
            )
        val challenge = published(user, definition)
        val participation = service.join(user, id(), challenge)
        val pool = Executors.newFixedThreadPool(2)
        try {
            val attempt =
                Callable {
                    try {
                        service.complete(user, id(), participation.participationId)
                        "completed"
                    } catch (error: ChallengeFailure) {
                        error.failure.name
                    }
                }
            val first = pool.submit(attempt)
            val second = pool.submit(attempt)
            assertThat(listOf(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
                .containsExactlyInAnyOrder("completed", "CHALLENGE_ALREADY_COMPLETED")
            assertThat(count("completion", participation.participationId)).isEqualTo(1L)
            assertThat(count("completion_outbox", participation.participationId)).isEqualTo(1L)
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun `rolled back completion leaves neither progress nor outbox and can be retried`() {
        val user = id()
        val definition =
            cumulative().copy(
                type = ChallengeType.COMPLETION,
                participationMode = ParticipationMode.MANUAL,
                progressMode = ProgressMode.MANUAL,
                target = null,
                rewards = emptyList(),
            )
        val challenge = published(user, definition)
        val participation = service.join(user, id(), challenge)
        val key = id()
        tx.executeWithoutResult { status ->
            service.complete(user, key, participation.participationId)
            status.setRollbackOnly()
        }
        assertThat(count("completion", participation.participationId)).isZero()
        assertThat(count("completion_outbox", participation.participationId)).isZero()
        service.complete(user, key, participation.participationId)
        assertThat(count("completion", participation.participationId)).isEqualTo(1L)
        assertThat(count("completion_outbox", participation.participationId)).isEqualTo(1L)

        service.join(user, id(), published(user, definition))
        val access = token(user)
        val first = json.readTree(request("GET", "/participations?limit=1", access).body())
        assertThat(first.path("hasNext").asBoolean()).isTrue()
        val cursor = first.path("nextCursor").asText()
        val second = json.readTree(request("GET", "/participations?limit=1&cursor=$cursor", access).body())
        assertThat(second.path("hasNext").asBoolean()).isFalse()
        assertThat(second.path("items").path(0)).isNotEqualTo(first.path("items").path(0))
        assertThat(request("GET", "/participations?cursor=$cursor", token(id())).statusCode()).isEqualTo(400)
    }

    private fun lockParticipation(participation: UUID) {
        jdbc
            .sql("select id from participation where id = ? for update")
            .param(participation)
            .query(UUID::class.java)
            .single()
    }

    private fun awaitParticipationWaiters(expected: Int) {
        // A row-lock waiter can wait on either a tuple lock or the transaction that owns the row.
        val waiters =
            jdbc.sql(
                """
                select count(distinct waiting.pid)
                from pg_locks waiting
                join pg_locks relation_lock using (pid)
                where not waiting.granted
                  and waiting.locktype in ('tuple', 'transactionid')
                  and relation_lock.relation = 'participation'::regclass
                  and relation_lock.database = (select oid from pg_database where datname = current_database())
                  and relation_lock.mode = 'RowShareLock'
                """.trimIndent(),
            )
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        do {
            if (waiters.query(Int::class.javaObjectType).single() == expected) return
            Thread.sleep(20)
        } while (System.nanoTime() < deadline)
        error("Timed out waiting for $expected HTTP progress requests to contend for the participation row")
    }

    private fun count(
        table: String,
        participation: UUID,
    ): Long =
        jdbc
            .sql("select count(*) from $table where participation_id = ?")
            .param(participation)
            .query(Long::class.javaObjectType)
            .single()

    private fun published(
        user: UUID,
        definition: Definition,
    ): UUID = service.create(user, id(), definition).challengeId.also { assertThat(service.publish(it)).isTrue() }

    private fun cumulative(): Definition =
        Definition(
            "Cumulative",
            "",
            ChallengeType.CUMULATIVE,
            ParticipationMode.AUTOMATIC,
            ProgressMode.SYSTEM_EVENT,
            Period(PeriodKind.ALWAYS, null, null),
            2,
            listOf(Reward(RewardKind.EXPERIENCE, amount = 7)),
        )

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

    private fun token(
        user: UUID,
        scope: String = "challenge.participation:read challenge.participation:write",
        mfa: Boolean = false,
        audience: Any = listOf("challenge-service", "web-bff"),
        issuer: String = ISSUER,
        active: Boolean = true,
    ): String {
        val now = Instant.now()
        val claims =
            JWTClaimsSet
                .Builder()
                .issuer(issuer)
                .subject(user.toString())
                .issueTime(Date.from(now.minusSeconds(if (active) 0 else 300)))
                .expirationTime(Date.from(now.plusSeconds(if (active) 300 else -120)))
                .jwtID(id().toString())
                .claim("client_id", "web-bff")
                .claim("scope", scope)
                .claim("roles", listOf("USER"))
                .claim("sid", id().toString())
                .claim("auth_time", now.epochSecond)
                .claim("amr", listOf(if (mfa) "mfa" else "pwd"))
                .build()
        val header =
            JWSHeader
                .Builder(JWSAlgorithm.RS256)
                .keyID(keyPair.keyID)
                .type(JOSEObjectType("at+jwt"))
                .build()
        val raw = claims.toJSONObject().apply { put("aud", audience) }
        return JWSObject(header, Payload(raw)).also { it.sign(RSASSASigner(keyPair)) }.serialize()
    }

    companion object {
        private const val ISSUER = "https://mock-issuer.invalid"
        private val VARYING_PARTICIPATION_FIELDS = setOf("participationId", "challengeId", "joinedAt", "lastCompletedAt")
        private val VARYING_COMPLETION_FIELDS = setOf("completionId", "participationId", "completedAt")
        private val postgres = PostgreSQLContainer(DockerImageName.parse("postgres:17.6-alpine"))
        private val broker = KafkaContainer(DockerImageName.parse("apache/kafka-native:4.1.0"))
        private val keyPair = RSAKeyGenerator(2048).keyID("mock-test-key").generate()
        private val client = HttpClient.newHttpClient()
        private val jwks = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            postgres.start()
            broker.start()
            jwks.createContext("/jwks") { exchange ->
                val payload = JWKSet(keyPair.toPublicJWK()).toString().toByteArray()
                exchange.responseHeaders.set("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, payload.size.toLong())
                exchange.responseBody.use { it.write(payload) }
            }
            jwks.start()
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
            registry.add("challenge.jwt.issuer") { ISSUER }
            registry.add("challenge.jwt.jwks") { "http://127.0.0.1:${jwks.address.port}/jwks" }
            registry.add("challenge.outbox.enabled") { false }
        }

        @JvmStatic
        @AfterAll
        fun stop() {
            jwks.stop(0)
            broker.stop()
            postgres.stop()
        }

        private fun id(): UUID = uuid7(Instant.now())
    }
}
