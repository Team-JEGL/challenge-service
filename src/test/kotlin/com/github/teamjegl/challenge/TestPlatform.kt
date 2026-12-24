package com.github.teamjegl.challenge

import com.github.teamjegl.challenge.adapter.COMPLETION_TOPIC
import com.github.teamjegl.challenge.adapter.CompletionRelay
import com.github.teamjegl.challenge.domain.uuid7
import com.nimbusds.jose.JOSEObjectType
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.JWSObject
import com.nimbusds.jose.Payload
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.crypto.RSASSAVerifier
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.KeyUse
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.SignedJWT
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.util.Date
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicReference

// Containers and the mock issuer are shared by every integration test class in the JVM.
object TestPlatform {
    const val ISSUER = "https://mock-issuer.invalid"
    private const val RELAY_ATTEMPTS = 10
    private const val RECEIVE_TIMEOUT_SECONDS = 20L
    private const val POLL_MILLIS = 500L
    private val postgres = PostgreSQLContainer(DockerImageName.parse("postgres:17.6-alpine"))
    private val broker = KafkaContainer(DockerImageName.parse("apache/kafka-native:4.1.0"))
    private val keyPair = RSAKeyGenerator(2048).keyID("mock-test-key").generate()
    private val serviceClientKey =
        RSAKeyGenerator(2048)
            .keyID("svc-challenge-test-key")
            .algorithm(JWSAlgorithm.RS256)
            .keyUse(KeyUse.SIGNATURE)
            .generate()
    private val serviceClientKeyFile: Path by lazy {
        Files.createTempFile("svc-challenge-test-", ".jwk.json").also {
            Files.writeString(it, serviceClientKey.toJSONString())
            it.toFile().deleteOnExit()
        }
    }
    private val jwks = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    private val rewardServer = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    private val rewardHandler = AtomicReference<(String, HttpExchange) -> Unit>()
    private val rewardCalls = CopyOnWriteArrayList<String>()
    private val tokenCalls = CopyOnWriteArrayList<Map<String, String>>()
    private val started by lazy {
        postgres.start()
        broker.start()
        jwks.executor = Executors.newCachedThreadPool()
        jwks.createContext("/jwks") { exchange ->
            val payload = JWKSet(keyPair.toPublicJWK()).toString().toByteArray()
            exchange.responseHeaders.set("Content-Type", "application/json")
            exchange.sendResponseHeaders(200, payload.size.toLong())
            exchange.responseBody.use { it.write(payload) }
        }
        jwks.createContext("/oauth2/token") { exchange -> handleTokenRequest(exchange) }
        jwks.start()
        rewardServer.executor = Executors.newCachedThreadPool()
        rewardServer.createContext("/api/v1/internal/badge-reward-eligibility/") { exchange ->
            handleEligibilityRequest(exchange)
        }
        rewardServer.start()
        Runtime.getRuntime().addShutdownHook(
            Thread {
                rewardServer.stop(0)
                jwks.stop(0)
                broker.stop()
                postgres.stop()
            },
        )
    }

    fun register(registry: DynamicPropertyRegistry) {
        started
        registry.add("spring.datasource.url", postgres::getJdbcUrl)
        registry.add("spring.datasource.username", postgres::getUsername)
        registry.add("spring.datasource.password", postgres::getPassword)
        registry.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
        registry.add("challenge.jwt.issuer") { ISSUER }
        registry.add("challenge.jwt.jwks") { "http://127.0.0.1:${jwks.address.port}/jwks" }
        registry.add("challenge.outbox.enabled") { false }
        registry.add("challenge.rewards.hidden-creation-enabled") { true }
        registry.add("challenge.rewards.badge-eligibility.enabled") { true }
        registry.add("challenge.rewards.badge-eligibility.base-url") { "http://127.0.0.1:${rewardServer.address.port}" }
        registry.add("challenge.rewards.badge-eligibility.token-url") { "http://127.0.0.1:${jwks.address.port}/oauth2/token" }
        registry.add("challenge.rewards.badge-eligibility.client-key-path") { serviceClientKeyFile.toString() }
        registry.add("challenge.rewards.badge-eligibility.timeout") { "PT0.8S" }
    }

    fun recordedRewardCalls(): List<String> = rewardCalls.toList()

    fun recordedTokenCalls(): List<Map<String, String>> = tokenCalls.toList()

    fun clearRecordedCalls() {
        rewardCalls.clear()
        tokenCalls.clear()
    }

    fun withRewardBehavior(
        handler: (badgeId: String, exchange: HttpExchange) -> Unit,
        block: () -> Unit,
    ) {
        val previous = rewardHandler.getAndSet(handler)
        try {
            block()
        } finally {
            rewardHandler.set(previous)
        }
    }

    fun respondEligibility(
        exchange: HttpExchange,
        badgeId: String,
        eligible: Boolean,
    ) {
        val payload = """{"badgeId":"$badgeId","eligible":$eligible}""".toByteArray()
        exchange.responseHeaders.set("Content-Type", "application/json")
        exchange.responseHeaders.set("Cache-Control", "no-store")
        exchange.sendResponseHeaders(200, payload.size.toLong())
        exchange.responseBody.use { it.write(payload) }
    }

    fun respondStatus(
        exchange: HttpExchange,
        status: Int,
        body: String = """{"code":"ERROR"}""",
    ) {
        val payload = body.toByteArray()
        exchange.responseHeaders.set("Content-Type", "application/json")
        exchange.sendResponseHeaders(status, payload.size.toLong())
        exchange.responseBody.use { it.write(payload) }
    }

    private fun handleTokenRequest(exchange: HttpExchange) {
        val raw = exchange.requestBody.readAllBytes().decodeToString()
        val form =
            raw
                .split('&')
                .filter { it.isNotBlank() }
                .associate { pair ->
                    val parts = pair.split('=', limit = 2)
                    URLDecoder.decode(parts[0], Charsets.UTF_8) to URLDecoder.decode(parts.getOrElse(1) { "" }, Charsets.UTF_8)
                }
        tokenCalls += form
        val validAssertion = verifyClientAssertion(form)
        if (!validAssertion) {
            respondStatus(exchange, 401, """{"error":"invalid_client"}""")
            return
        }
        val accessToken = serviceToken("svc-challenge", "reward.badge:verify", listOf("reward-service"))
        val payload =
            """{"access_token":"$accessToken","token_type":"Bearer","expires_in":300,"scope":"reward.badge:verify"}"""
                .toByteArray()
        exchange.responseHeaders.set("Content-Type", "application/json")
        exchange.sendResponseHeaders(200, payload.size.toLong())
        exchange.responseBody.use { it.write(payload) }
    }

    private fun verifyClientAssertion(form: Map<String, String>): Boolean {
        val assertion = form["client_assertion"] ?: return false
        val jwt = SignedJWT.parse(assertion)
        val expectedAudience = "http://127.0.0.1:${jwks.address.port}/oauth2/token"
        return form["grant_type"] == "client_credentials" &&
            form["scope"] == "reward.badge:verify" &&
            form["client_id"] == "svc-challenge" &&
            form["client_assertion_type"] == "urn:ietf:params:oauth:client-assertion-type:jwt-bearer" &&
            jwt.verify(RSASSAVerifier(serviceClientKey.toPublicJWK())) &&
            jwt.header.algorithm == JWSAlgorithm.RS256 &&
            jwt.header.keyID == serviceClientKey.keyID &&
            jwt.jwtClaimsSet.issuer == "svc-challenge" &&
            jwt.jwtClaimsSet.subject == "svc-challenge" &&
            expectedAudience in jwt.jwtClaimsSet.audience &&
            !jwt.jwtClaimsSet.jwtid.isNullOrBlank()
    }

    private fun handleEligibilityRequest(exchange: HttpExchange) {
        val badgeId = exchange.requestURI.path.removePrefix("/api/v1/internal/badge-reward-eligibility/")
        rewardCalls += badgeId
        val authHeader = exchange.requestHeaders.getFirst("Authorization").orEmpty()
        if (!verifyServiceBearerToken(authHeader)) {
            respondStatus(exchange, 401, """{"code":"AUTH_UNAUTHENTICATED"}""")
            return
        }
        val custom = rewardHandler.get()
        if (custom != null) {
            custom(badgeId, exchange)
        } else {
            respondEligibility(exchange, badgeId, true)
        }
    }

    private fun verifyServiceBearerToken(header: String): Boolean {
        if (!header.startsWith("Bearer ")) return false
        val jwt = SignedJWT.parse(header.removePrefix("Bearer "))
        val claims = jwt.jwtClaimsSet
        return jwt.verify(RSASSAVerifier(keyPair.toPublicJWK())) &&
            claims.issuer == ISSUER &&
            claims.subject == "svc-challenge" &&
            claims.getStringClaim("client_id") == "svc-challenge" &&
            "reward-service" in claims.audience &&
            "reward.badge:verify" in claims.getStringClaim("scope").orEmpty().split(' ')
    }

    private fun serviceToken(
        clientId: String,
        scope: String,
        audience: List<String>,
    ): String {
        val now = Instant.now()
        val claims =
            JWTClaimsSet
                .Builder()
                .issuer(ISSUER)
                .subject(clientId)
                .audience(audience)
                .issueTime(Date.from(now))
                .expirationTime(Date.from(now.plusSeconds(300)))
                .jwtID(id().toString())
                .claim("client_id", clientId)
                .claim("scope", scope)
                .build()
        val header = JWSHeader.Builder(JWSAlgorithm.RS256).keyID(keyPair.keyID).build()
        return SignedJWT(header, claims).apply { sign(RSASSASigner(keyPair)) }.serialize()
    }

    fun id(): UUID = uuid7(Instant.now())

    @Suppress("LongParameterList")
    fun token(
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

    // Relays pending outbox rows and returns the raw completion event published for the participation key.
    fun receiveCompletion(
        jdbc: JdbcClient,
        tx: TransactionTemplate,
        kafka: KafkaTemplate<String, String>,
        key: String,
    ): String =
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
            repeat(RELAY_ATTEMPTS) { relay.sendNext() }
            val deadline = Instant.now().plusSeconds(RECEIVE_TIMEOUT_SECONDS)
            var matching = emptyList<String>()
            while (matching.isEmpty() && Instant.now() < deadline) {
                matching =
                    consumer.poll(Duration.ofMillis(POLL_MILLIS)).filter { it.key() == key }.map {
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
            matching.single()
        }
}
