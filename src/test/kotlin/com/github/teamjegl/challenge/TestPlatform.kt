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
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jwt.JWTClaimsSet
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
import java.time.Duration
import java.time.Instant
import java.util.Date
import java.util.UUID

// Containers and the mock issuer are shared by every integration test class in the JVM.
object TestPlatform {
    const val ISSUER = "https://mock-issuer.invalid"
    private const val RELAY_ATTEMPTS = 10
    private const val RECEIVE_TIMEOUT_SECONDS = 20L
    private const val POLL_MILLIS = 500L
    private val postgres = PostgreSQLContainer(DockerImageName.parse("postgres:17.6-alpine"))
    private val broker = KafkaContainer(DockerImageName.parse("apache/kafka-native:4.1.0"))
    private val keyPair = RSAKeyGenerator(2048).keyID("mock-test-key").generate()
    private val jwks = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    private val started by lazy {
        postgres.start()
        broker.start()
        jwks.createContext("/jwks") { exchange ->
            val payload = JWKSet(keyPair.toPublicJWK()).toString().toByteArray()
            exchange.responseHeaders.set("Content-Type", "application/json")
            exchange.sendResponseHeaders(200, payload.size.toLong())
            exchange.responseBody.use { it.write(payload) }
        }
        jwks.start()
        Runtime.getRuntime().addShutdownHook(
            Thread {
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
