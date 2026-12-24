package com.github.teamjegl.challenge.adapter

import com.github.teamjegl.challenge.application.ChallengeFailure
import com.github.teamjegl.challenge.application.Failure
import com.github.teamjegl.challenge.domain.uuid7
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.crypto.RSASSAVerifier
import com.nimbusds.jose.jwk.KeyUse
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jwt.SignedJWT
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.nio.file.Files
import java.nio.file.Path
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class RewardBadgeEligibilityClientTest {
    private val signingKey =
        RSAKeyGenerator(2048)
            .keyID("svc-challenge-unit-key")
            .algorithm(JWSAlgorithm.RS256)
            .keyUse(KeyUse.SIGNATURE)
            .generate()

    private val servers = mutableListOf<HttpServer>()

    @AfterEach
    fun tearDown() {
        servers.forEach { it.stop(0) }
        servers.clear()
    }

    @Test
    fun `issues private_key_jwt token, caches it, and verifies badge eligibility`() {
        val tokenForms = CopyOnWriteArrayList<Map<String, String>>()
        val badgeCalls = CopyOnWriteArrayList<Pair<String, String>>()
        val eligibleBadge = uuid7(Instant.now()).toString()
        val ineligibleBadge = uuid7(Instant.now().plusMillis(1)).toString()
        val customAudience = "https://auth.example.invalid/oauth2/token"

        val server =
            startServer(
                tokenHandler = { exchange ->
                    tokenForms += parseForm(exchange)
                    respondJson(
                        exchange,
                        200,
                        """{"access_token":"svc-tok-1","token_type":"Bearer","expires_in":300,"scope":"reward.badge:verify"}""",
                    )
                },
                rewardHandler = { badgeId, exchange ->
                    badgeCalls += badgeId to exchange.requestHeaders.getFirst("Authorization").orEmpty()
                    val eligible = badgeId == eligibleBadge
                    respondJson(exchange, 200, """{"badgeId":"$badgeId","eligible":$eligible,"ignoredFutureField":"ok"}""")
                },
            )
        val settings = settingsFor(server, assertionAudience = customAudience)
        val clock = MutableClock(Instant.parse("2026-12-24T00:00:00Z"))
        val verifier = RewardBadgeEligibilityClient(settings, settings.loadSigningKey(), clock)

        assertThat(verifier.allEligible(emptyList())).isTrue()
        assertThat(verifier.allEligible(listOf(eligibleBadge))).isTrue()
        assertThat(verifier.allEligible(listOf(eligibleBadge, ineligibleBadge))).isFalse()

        // Token was cached across all eligibility calls.
        assertThat(tokenForms).hasSize(1)
        val form = tokenForms.single()
        assertThat(form["grant_type"]).isEqualTo("client_credentials")
        assertThat(form["scope"]).isEqualTo("reward.badge:verify")
        assertThat(form["client_id"]).isEqualTo("svc-challenge")
        assertThat(form["client_assertion_type"]).isEqualTo("urn:ietf:params:oauth:client-assertion-type:jwt-bearer")
        val assertion = SignedJWT.parse(form.getValue("client_assertion"))
        assertThat(assertion.verify(RSASSAVerifier(signingKey.toPublicJWK()))).isTrue()
        assertThat(assertion.header.algorithm).isEqualTo(JWSAlgorithm.RS256)
        assertThat(assertion.header.keyID).isEqualTo("svc-challenge-unit-key")
        assertThat(assertion.jwtClaimsSet.issuer).isEqualTo("svc-challenge")
        assertThat(assertion.jwtClaimsSet.subject).isEqualTo("svc-challenge")
        assertThat(assertion.jwtClaimsSet.audience).containsExactly(customAudience)
        assertThat(assertion.jwtClaimsSet.jwtid).isNotBlank()

        // Every badge in the multi-badge call was checked with the Bearer token.
        assertThat(badgeCalls).containsExactly(
            eligibleBadge to "Bearer svc-tok-1",
            eligibleBadge to "Bearer svc-tok-1",
            ineligibleBadge to "Bearer svc-tok-1",
        )

        // Advance clock past refresh margin (300 - 60 = 240s) and confirm token refreshes.
        clock.advance(Duration.ofSeconds(241))
        assertThat(verifier.allEligible(listOf(eligibleBadge))).isTrue()
        assertThat(tokenForms).hasSize(2)
    }

    @Test
    fun `reissues cached token once on 401 and fails closed if fresh token is also rejected`() {
        val tokenCounter = AtomicInteger(0)
        val rewardCalls = AtomicInteger(0)
        val badgeId = uuid7(Instant.now()).toString()
        val failAllAuth = AtomicReference(false)

        val server =
            startServer(
                tokenHandler = { exchange ->
                    val n = tokenCounter.incrementAndGet()
                    respondJson(
                        exchange,
                        200,
                        """{"access_token":"tok-$n","token_type":"Bearer","expires_in":300,"scope":"reward.badge:verify"}""",
                    )
                },
                rewardHandler = { id, exchange ->
                    val auth = exchange.requestHeaders.getFirst("Authorization")
                    rewardCalls.incrementAndGet()
                    if (failAllAuth.get() || (auth == "Bearer tok-1" && rewardCalls.get() == 2)) {
                        respondJson(exchange, 401, """{"code":"AUTH_UNAUTHENTICATED"}""")
                    } else {
                        respondJson(exchange, 200, """{"badgeId":"$id","eligible":true}""")
                    }
                },
            )
        val settings = settingsFor(server)
        val verifier = RewardBadgeEligibilityClient(settings, settings.loadSigningKey(), Clock.systemUTC())

        // Warm cache with tok-1.
        assertThat(verifier.allEligible(listOf(badgeId))).isTrue()
        assertThat(tokenCounter.get()).isEqualTo(1)

        // Second call gets 401 on cached tok-1, reissues tok-2, and recovers.
        assertThat(verifier.allEligible(listOf(badgeId))).isTrue()
        assertThat(tokenCounter.get()).isEqualTo(2)
        assertThat(rewardCalls.get()).isEqualTo(3)

        // Persistent 401 on cached tok-2 reissues once (tok-3) and fails closed.
        failAllAuth.set(true)
        assertThatThrownBy { verifier.allEligible(listOf(badgeId)) }
            .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                assertThat(it.failure).isEqualTo(Failure.DEPENDENCY_UNAVAILABLE)
            }
        assertThat(tokenCounter.get()).isEqualTo(3)

        // Cache is now empty; fresh tok-4 getting 401 fails immediately without a second retry.
        val callsBefore = rewardCalls.get()
        assertThatThrownBy { verifier.allEligible(listOf(badgeId)) }
            .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                assertThat(it.failure).isEqualTo(Failure.DEPENDENCY_UNAVAILABLE)
            }
        assertThat(tokenCounter.get()).isEqualTo(4)
        assertThat(rewardCalls.get()).isEqualTo(callsBefore + 1)
    }

    @Test
    fun `fails closed on reward HTTP errors, redirects, timeouts, and malformed bodies`() {
        val badgeId = uuid7(Instant.now()).toString()
        val otherBadgeId = uuid7(Instant.now().plusMillis(5)).toString()

        val badRewardResponses: List<(String, HttpExchange) -> Unit> =
            listOf(
                { _, ex -> respondJson(ex, 500, """{"code":"INTERNAL_ERROR"}""") },
                { _, ex -> respondJson(ex, 503, """{"code":"DEPENDENCY_UNAVAILABLE"}""") },
                { _, ex -> respondJson(ex, 403, """{"code":"AUTH_FORBIDDEN"}""") },
                { _, ex -> respondJson(ex, 404, """{"code":"NOT_FOUND"}""") },
                { _, ex -> respondJson(ex, 400, """{"code":"VALIDATION_FAILED"}""") },
                { _, ex ->
                    ex.responseHeaders.set("Location", "http://127.0.0.1:1/leak")
                    ex.sendResponseHeaders(302, -1)
                    ex.close()
                },
                { _, ex ->
                    val payload = "<html>oops</html>".toByteArray()
                    ex.responseHeaders.set("Content-Type", "text/html")
                    ex.sendResponseHeaders(200, payload.size.toLong())
                    ex.responseBody.use { it.write(payload) }
                },
                { _, ex -> respondJson(ex, 200, """{"badgeId":"$otherBadgeId","eligible":true}""") },
                { _, ex -> respondJson(ex, 200, """{"badgeId":"$badgeId","eligible":"true"}""") },
                { _, ex -> respondJson(ex, 200, """{"badgeId":"$badgeId"}""") },
                { _, ex -> respondJson(ex, 200, "not-json") },
                { _, ex -> respondJson(ex, 200, """{"badgeId":"$badgeId","eligible":true,"pad":"${"a".repeat(70_000)}"}""") },
                { _, ex ->
                    Thread.sleep(350)
                    respondJson(ex, 200, """{"badgeId":"$badgeId","eligible":true}""")
                },
            )

        val currentReward = AtomicReference<(String, HttpExchange) -> Unit>()
        val server =
            startServer(
                tokenHandler = { ex ->
                    respondJson(ex, 200, """{"access_token":"tok","token_type":"Bearer","expires_in":300,"scope":"reward.badge:verify"}""")
                },
                rewardHandler = { id, ex -> currentReward.get()(id, ex) },
            )
        val settings = settingsFor(server, timeout = Duration.ofMillis(150))
        val verifier = RewardBadgeEligibilityClient(settings, settings.loadSigningKey(), Clock.systemUTC())

        badRewardResponses.forEach { behavior ->
            currentReward.set(behavior)
            assertThatThrownBy { verifier.allEligible(listOf(badgeId)) }
                .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                    assertThat(it.failure).isEqualTo(Failure.DEPENDENCY_UNAVAILABLE)
                }
        }
    }

    @Test
    fun `fails closed on token endpoint errors and malformed token responses`() {
        val badgeId = uuid7(Instant.now()).toString()
        val badTokenResponses: List<(HttpExchange) -> Unit> =
            listOf(
                { ex -> respondJson(ex, 401, """{"error":"invalid_client"}""") },
                { ex -> respondJson(ex, 500, """{"error":"server_error"}""") },
                { ex -> respondJson(ex, 200, """{"access_token":"tok","token_type":"Basic","expires_in":300}""") },
                { ex -> respondJson(ex, 200, """{"access_token":"bad token\n","token_type":"Bearer","expires_in":300}""") },
                { ex -> respondJson(ex, 200, """{"access_token":"tok","token_type":"Bearer","expires_in":0}""") },
                { ex -> respondJson(ex, 200, """{"access_token":"tok","token_type":"Bearer","expires_in":300,"scope":"other:scope"}""") },
            )

        badTokenResponses.forEach { tokenBehavior ->
            val badTokenServer =
                startServer(
                    tokenHandler = tokenBehavior,
                    rewardHandler = { id, ex ->
                        respondJson(ex, 200, """{"badgeId":"$id","eligible":true}""")
                    },
                )
            val badTokenVerifier = RewardBadgeEligibilityClient(settingsFor(badTokenServer), signingKey, Clock.systemUTC())
            assertThatThrownBy { badTokenVerifier.allEligible(listOf(badgeId)) }
                .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                    assertThat(it.failure).isEqualTo(Failure.DEPENDENCY_UNAVAILABLE)
                }
        }
    }

    @Test
    fun `loads signing key from file path or inline setting and validates configuration`(
        @TempDir tempDir: Path,
    ) {
        val keyFile = tempDir.resolve("svc-challenge.jwk.json")
        Files.writeString(keyFile, signingKey.toJSONString())

        val fromPath =
            BadgeEligibilitySettings(
                baseUrl = "https://reward.internal",
                tokenUrl = "https://auth.internal/oauth2/token",
                clientKeyPath = keyFile.toString(),
            )
        fromPath.validate()
        assertThat(fromPath.loadSigningKey().keyID).isEqualTo(signingKey.keyID)
        assertThat(fromPath.resolvedAssertionAudience()).isEqualTo("https://auth.internal/oauth2/token")

        val inline =
            BadgeEligibilitySettings(
                baseUrl = "https://reward.internal",
                tokenUrl = "https://auth.internal/oauth2/token",
                clientKey = signingKey.toJSONString(),
            )
        inline.validate()
        assertThat(inline.toString()).doesNotContain("\"d\"").doesNotContain(signingKey.toJSONString())

        // Both key path and inline key set -> rejected.
        assertThatThrownBy { inline.copy(clientKeyPath = keyFile.toString()).validate() }
            .isInstanceOf(IllegalArgumentException::class.java)

        // Partial configuration -> rejected.
        assertThatThrownBy { BadgeEligibilitySettings(baseUrl = "https://reward.internal").validate() }
            .isInstanceOf(IllegalArgumentException::class.java)

        // Public key only -> rejected.
        val publicOnly = inline.copy(clientKey = signingKey.toPublicJWK().toJSONString())
        assertThatThrownBy { publicOnly.loadSigningKey() }
            .isInstanceOf(IllegalArgumentException::class.java)

        // Unconfigured verifier fails closed.
        val unconfigured = RewardBadgeEligibilityConfiguration().badgeRewardEligibilityVerifier(BadgeEligibilitySettings())
        assertThatThrownBy { unconfigured.allEligible(listOf(uuid7(Instant.now()).toString())) }
            .isInstanceOfSatisfying(ChallengeFailure::class.java) {
                assertThat(it.failure).isEqualTo(Failure.DEPENDENCY_UNAVAILABLE)
            }
    }

    private fun settingsFor(
        server: HttpServer,
        assertionAudience: String = "",
        timeout: Duration = Duration.ofSeconds(2),
    ): BadgeEligibilitySettings =
        BadgeEligibilitySettings(
            baseUrl = "http://127.0.0.1:${server.address.port}",
            tokenUrl = "http://127.0.0.1:${server.address.port}/oauth2/token",
            assertionAudience = assertionAudience,
            clientKey = signingKey.toJSONString(),
            timeout = timeout,
        )

    private fun startServer(
        tokenHandler: (HttpExchange) -> Unit,
        rewardHandler: (String, HttpExchange) -> Unit,
    ): HttpServer {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.executor = Executors.newCachedThreadPool()
        server.createContext("/oauth2/token") { tokenHandler(it) }
        server.createContext("/api/v1/internal/badge-reward-eligibility/") { exchange ->
            val badgeId = exchange.requestURI.path.removePrefix("/api/v1/internal/badge-reward-eligibility/")
            rewardHandler(badgeId, exchange)
        }
        server.start()
        servers += server
        return server
    }

    private fun parseForm(exchange: HttpExchange): Map<String, String> =
        exchange.requestBody
            .readAllBytes()
            .decodeToString()
            .split('&')
            .filter { it.isNotBlank() }
            .associate { pair ->
                val parts = pair.split('=', limit = 2)
                URLDecoder.decode(parts[0], Charsets.UTF_8) to URLDecoder.decode(parts.getOrElse(1) { "" }, Charsets.UTF_8)
            }

    private fun respondJson(
        exchange: HttpExchange,
        status: Int,
        body: String,
    ) {
        val bytes = body.toByteArray()
        exchange.responseHeaders.set("Content-Type", "application/json")
        exchange.sendResponseHeaders(status, bytes.size.toLong())
        exchange.responseBody.use { it.write(bytes) }
    }

    private class MutableClock(
        private var current: Instant,
    ) : Clock() {
        fun advance(duration: Duration) {
            current = current.plus(duration)
        }

        override fun getZone() = ZoneOffset.UTC

        override fun withZone(zone: java.time.ZoneId) = this

        override fun instant() = current
    }
}
