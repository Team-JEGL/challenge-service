package com.github.teamjegl.challenge.adapter

import com.github.teamjegl.challenge.application.BadgeRewardEligibilityVerifier
import com.github.teamjegl.challenge.application.ChallengeFailure
import com.github.teamjegl.challenge.application.Failure
import com.github.teamjegl.challenge.domain.isUuid7
import com.nimbusds.jose.JOSEException
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.KeyUse
import com.nimbusds.jose.jwk.RSAKey
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.SignedJWT
import org.slf4j.LoggerFactory
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import tools.jackson.core.JacksonException
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.text.ParseException
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.Date
import java.util.UUID
import java.util.concurrent.ExecutionException
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.ReentrantLock

/**
 * Connection settings for the reward-service internal badge reward eligibility API
 * (`GET /api/v1/internal/badge-reward-eligibility/{badgeId}`, scope `reward.badge:verify`, D-V41-105~107).
 *
 * The signing key is loaded from [clientKeyPath] (mounted private RSA JWK file) or [clientKey] (inline private RSA JWK)
 * and is used locally for `private_key_jwt` client assertions; it is never sent over the network or logged.
 */
@ConfigurationProperties("challenge.rewards.badge-eligibility")
data class BadgeEligibilitySettings(
    val enabled: Boolean = true,
    val baseUrl: String = "",
    val tokenUrl: String = "",
    val assertionAudience: String = "",
    val clientId: String = DEFAULT_CLIENT_ID,
    val clientKeyPath: String = "",
    val clientKey: String = "",
    val timeout: Duration = Duration.ofSeconds(DEFAULT_TIMEOUT_SECONDS),
    val maxConcurrent: Int = DEFAULT_MAX_CONCURRENT,
) {
    private val hasKey: Boolean get() = clientKeyPath.isNotBlank() || clientKey.isNotBlank()
    private val anyConnectionSetting: Boolean
        get() = listOf(baseUrl, tokenUrl, assertionAudience, clientKeyPath, clientKey).any(String::isNotBlank)

    val configured: Boolean
        get() = baseUrl.isNotBlank() && tokenUrl.isNotBlank() && clientId.isNotBlank() && hasKey

    fun validate() {
        require(timeout > Duration.ZERO) { "challenge.rewards.badge-eligibility.timeout must be positive" }
        require(maxConcurrent > 0) { "challenge.rewards.badge-eligibility.max-concurrent must be positive" }
        require(clientId.isNotBlank()) { "challenge.rewards.badge-eligibility.client-id must not be blank" }
        if (!anyConnectionSetting) return
        require(clientKeyPath.isBlank() || clientKey.isBlank()) {
            "Configure either challenge.rewards.badge-eligibility.client-key-path or client-key, not both"
        }
        require(configured) {
            "Incomplete reward badge eligibility client settings: base-url, token-url, and a client key are all required"
        }
        originEndpoint(baseUrl)
        httpEndpoint(tokenUrl)
        if (assertionAudience.isNotBlank()) httpEndpoint(assertionAudience)
    }

    fun loadSigningKey(): RSAKey {
        val raw =
            if (clientKeyPath.isNotBlank()) {
                Files.readString(Path.of(clientKeyPath))
            } else {
                clientKey
            }
        val key = RSAKey.parse(raw)
        require(key.isPrivate && key.size() >= MINIMUM_KEY_BITS && !key.keyID.isNullOrBlank()) {
            "svc-challenge signing key must be a private RSA JWK (>= 2048 bits) with kid"
        }
        require(key.algorithm == null || key.algorithm == JWSAlgorithm.RS256) {
            "svc-challenge signing key alg must be RS256"
        }
        require(key.keyUse == null || key.keyUse == KeyUse.SIGNATURE) {
            "svc-challenge signing key use must be sig"
        }
        return key
    }

    fun resolvedAssertionAudience(): String = assertionAudience.ifBlank { tokenUrl }

    // Never expose private key contents in logs or diagnostics.
    override fun toString(): String = "BadgeEligibilitySettings(enabled=$enabled, baseUrl=$baseUrl, tokenUrl=$tokenUrl, clientId=$clientId)"

    companion object {
        const val DEFAULT_CLIENT_ID = "svc-challenge"
        const val DEFAULT_TIMEOUT_SECONDS = 3L
        const val DEFAULT_MAX_CONCURRENT = 16
        const val MINIMUM_KEY_BITS = 2048
    }
}

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(BadgeEligibilitySettings::class)
class RewardBadgeEligibilityConfiguration {
    @Bean
    fun badgeRewardEligibilityVerifier(settings: BadgeEligibilitySettings): BadgeRewardEligibilityVerifier {
        settings.validate()
        if (!settings.configured) {
            LoggerFactory
                .getLogger(RewardBadgeEligibilityConfiguration::class.java)
                .warn("reward badge eligibility client is not configured; challenges with BADGE rewards fail closed")
            return BadgeRewardEligibilityVerifier { throw ChallengeFailure(Failure.DEPENDENCY_UNAVAILABLE) }
        }
        return RewardBadgeEligibilityClient(settings, settings.loadSigningKey(), Clock.systemUTC())
    }
}

/**
 * [BadgeRewardEligibilityVerifier] backed by reward-service's internal badge reward eligibility API.
 *
 * Every verification call is bounded end to end by [BadgeEligibilitySettings.timeout] (permit, token acquisition,
 * HTTP calls, and response body reading) and caps every response body at [MAX_RESPONSE_BYTES]. Redirects are never
 * followed so bearer tokens cannot leave the configured host. Any failure — timeout, connection error, non-200 status
 * (including 401/403/404/429/5xx), wrong content type, oversized or malformed body, or mismatched `badgeId` — throws
 * [ChallengeFailure] with [Failure.DEPENDENCY_UNAVAILABLE] (fail-closed).
 */
class RewardBadgeEligibilityClient(
    private val settings: BadgeEligibilitySettings,
    signingKey: RSAKey,
    clock: Clock,
    private val client: HttpClient = defaultClient(settings.timeout),
) : BadgeRewardEligibilityVerifier {
    private val baseOrigin = originEndpoint(settings.baseUrl)
    private val permits = Semaphore(settings.maxConcurrent.coerceAtLeast(1))
    private val tokens =
        ServiceTokenClient(
            tokenUrl = httpEndpoint(settings.tokenUrl),
            assertionAudience = settings.resolvedAssertionAudience(),
            clientId = settings.clientId,
            signingKey = signingKey,
            clock = clock,
            client = client,
        )
    private val logger = LoggerFactory.getLogger(javaClass)

    override fun allEligible(badgeIds: List<String>): Boolean {
        if (badgeIds.isEmpty()) return true
        val deadline = System.nanoTime() + settings.timeout.toNanos()
        acquirePermit(deadline)
        try {
            var allOk = true
            for (badgeId in badgeIds) {
                require(isUuid7(badgeId))
                if (!verifySingle(badgeId, deadline)) {
                    allOk = false
                }
            }
            return allOk
        } finally {
            permits.release()
        }
    }

    private fun acquirePermit(deadline: Long) {
        val acquired =
            try {
                permits.tryAcquire(remainingNanos(deadline), TimeUnit.NANOSECONDS)
            } catch (failure: InterruptedException) {
                Thread.currentThread().interrupt()
                logFailure("permit", failure.javaClass.simpleName)
                false
            } catch (failure: TimeoutException) {
                logFailure("permit", failure.javaClass.simpleName)
                false
            }
        if (!acquired) {
            logFailure("permit", "TimeoutException")
            throw ChallengeFailure(Failure.DEPENDENCY_UNAVAILABLE)
        }
    }

    private fun verifySingle(
        badgeId: String,
        deadline: Long,
    ): Boolean {
        val stage = arrayOf("token")
        return attempt(stage) {
            val acquired = tokens.current(deadline)
            stage[0] = "eligibility"
            val first = requestEligibility(badgeId, acquired.token.value, deadline)
            if (first.statusCode() == HttpURLConnection.HTTP_UNAUTHORIZED) {
                tokens.reject(acquired.token)
                if (!acquired.cached) {
                    throw RewardHttpException(HttpURLConnection.HTTP_UNAUTHORIZED)
                }
                // A cached token may have been revoked or rotated; reissue once within the remaining deadline.
                stage[0] = "token"
                val refreshed = tokens.current(deadline)
                stage[0] = "eligibility"
                val second = requestEligibility(badgeId, refreshed.token.value, deadline)
                if (second.statusCode() == HttpURLConnection.HTTP_UNAUTHORIZED) {
                    tokens.reject(refreshed.token)
                }
                parseEligibility(second, badgeId)
            } else {
                parseEligibility(first, badgeId)
            }
        } ?: throw ChallengeFailure(Failure.DEPENDENCY_UNAVAILABLE)
    }

    private fun attempt(
        stage: Array<String>,
        action: () -> Boolean,
    ): Boolean? =
        try {
            action()
        } catch (failure: InterruptedException) {
            Thread.currentThread().interrupt()
            logFailure(stage[0], failure.javaClass.simpleName)
        } catch (failure: RewardHttpException) {
            logFailure(stage[0], "HTTP ${failure.status}")
        } catch (failure: IOException) {
            logFailure(stage[0], failure.javaClass.simpleName)
        } catch (failure: TimeoutException) {
            logFailure(stage[0], failure.javaClass.simpleName)
        } catch (failure: JOSEException) {
            logFailure(stage[0], failure.javaClass.simpleName)
        } catch (failure: ParseException) {
            logFailure(stage[0], failure.javaClass.simpleName)
        } catch (failure: JacksonException) {
            logFailure(stage[0], failure.javaClass.simpleName)
        } catch (failure: IllegalStateException) {
            logFailure(stage[0], failure.javaClass.simpleName)
        }

    private fun requestEligibility(
        badgeId: String,
        accessToken: String,
        deadline: Long,
    ): HttpResponse<ByteArray> {
        val request =
            HttpRequest
                .newBuilder(baseOrigin.resolve("$ELIGIBILITY_PATH_PREFIX$badgeId"))
                .header("Authorization", "Bearer $accessToken")
                .GET()
        return send(client, request, deadline)
    }

    private fun parseEligibility(
        response: HttpResponse<ByteArray>,
        expectedBadgeId: String,
    ): Boolean {
        val root = jsonObject(response)
        val badgeId = root.get("badgeId")
        val eligible = root.get("eligible")
        check(badgeId != null && badgeId.isString && badgeId.stringValue() == expectedBadgeId)
        check(eligible != null && eligible.isBoolean)
        return eligible.booleanValue()
    }

    private fun logFailure(
        stage: String,
        reason: String,
    ): Nothing? {
        // Never log response bodies, tokens, or badge codes; only the stage and status/type.
        logger.warn("reward badge eligibility verification failed stage={} reason={}", stage, reason)
        return null
    }

    companion object {
        const val ELIGIBILITY_PATH_PREFIX = "/api/v1/internal/badge-reward-eligibility/"

        private fun defaultClient(timeout: Duration): HttpClient =
            HttpClient
                .newBuilder()
                .connectTimeout(timeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build()
    }
}

/**
 * Cached `client_credentials` token client for `svc-challenge`, authenticated with `private_key_jwt` (RS256).
 * Requests scope `reward.badge:verify` (whose registered audience on auth-service is `reward-service`).
 */
internal class ServiceTokenClient(
    private val tokenUrl: URI,
    private val assertionAudience: String,
    private val clientId: String,
    private val signingKey: RSAKey,
    private val clock: Clock,
    private val client: HttpClient,
) {
    class Token(
        val value: String,
        val refreshAt: Instant,
    ) {
        override fun toString(): String = "Token(refreshAt=$refreshAt)"
    }

    class Acquired(
        val token: Token,
        val cached: Boolean,
    )

    private val cached = AtomicReference<Token>()
    private val lock = ReentrantLock()

    fun reject(token: Token) {
        cached.compareAndSet(token, null)
    }

    fun current(deadline: Long): Acquired {
        val existing = cached.get()
        if (existing != null && clock.instant() < existing.refreshAt) {
            return Acquired(existing, cached = true)
        }
        return acquireLocked(deadline)
    }

    private fun acquireLocked(deadline: Long): Acquired {
        if (!lock.tryLock(remainingNanos(deadline), TimeUnit.NANOSECONDS)) throw TimeoutException()
        try {
            val now = clock.instant()
            val existing = cached.get()
            return if (existing != null && now < existing.refreshAt) {
                Acquired(existing, cached = true)
            } else {
                Acquired(issue(now, deadline).also(cached::set), cached = false)
            }
        } finally {
            lock.unlock()
        }
    }

    private fun issue(
        now: Instant,
        deadline: Long,
    ): Token {
        val form =
            mapOf(
                "grant_type" to "client_credentials",
                "scope" to SCOPE,
                "client_id" to clientId,
                "client_assertion_type" to ASSERTION_TYPE,
                "client_assertion" to assertion(now),
            ).entries.joinToString("&") { (name, value) -> "$name=${URLEncoder.encode(value, Charsets.UTF_8)}" }
        val request =
            HttpRequest
                .newBuilder(tokenUrl)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form))
        val root = jsonObject(send(client, request, deadline))
        val type = root.get("token_type")
        val value = root.get("access_token")
        val scope = root.get("scope")
        val expiry = root.get("expires_in")
        check(type != null && type.isString && type.stringValue().equals("Bearer", ignoreCase = true))
        val tokenValue = value?.takeIf { it.isString }?.stringValue()
        check(tokenValue != null && tokenValue.length <= MAX_TOKEN_LENGTH && BEARER_TOKEN.matches(tokenValue))
        check(scope == null || (scope.isString && SCOPE in scope.stringValue().split(' ')))
        check(expiry != null && expiry.isIntegralNumber && expiry.canConvertToLong() && expiry.longValue() > 0)
        val seconds = expiry.longValue()
        val refreshSeconds = seconds - minOf(REFRESH_MARGIN_SECONDS, seconds / 2)
        return Token(tokenValue, now.plusSeconds(refreshSeconds))
    }

    private fun assertion(now: Instant): String {
        val claims =
            JWTClaimsSet
                .Builder()
                .issuer(clientId)
                .subject(clientId)
                .audience(assertionAudience)
                .issueTime(Date.from(now))
                .expirationTime(Date.from(now.plusSeconds(ASSERTION_TTL_SECONDS)))
                .jwtID(UUID.randomUUID().toString())
                .build()
        val header = JWSHeader.Builder(JWSAlgorithm.RS256).keyID(signingKey.keyID).build()
        return SignedJWT(header, claims).apply { sign(RSASSASigner(signingKey)) }.serialize()
    }

    companion object {
        const val SCOPE = "reward.badge:verify"
        const val ASSERTION_TYPE = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
        private const val REFRESH_MARGIN_SECONDS = 60L
        private const val ASSERTION_TTL_SECONDS = 60L
        private const val MAX_TOKEN_LENGTH = 4096
        private val BEARER_TOKEN = Regex("[A-Za-z0-9._~+/-]+=*")
    }
}

internal const val MAX_RESPONSE_BYTES = 65_536L

private val strictMapper =
    JsonMapper
        .builder()
        .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY, DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .build()

private class RewardHttpException(
    val status: Int,
) : IOException("HTTP $status")

private fun remainingNanos(deadline: Long): Long {
    val left = deadline - System.nanoTime()
    if (left <= 0) throw TimeoutException()
    return left
}

private fun httpEndpoint(url: String): URI =
    URI.create(url).also {
        require(it.scheme in setOf("http", "https") && it.host != null && it.rawUserInfo == null)
        require(it.rawQuery == null && it.rawFragment == null)
    }

private fun originEndpoint(url: String): URI =
    httpEndpoint(url).also {
        require(it.rawPath.isNullOrEmpty() || it.rawPath == "/")
    }

private fun send(
    client: HttpClient,
    request: HttpRequest.Builder,
    deadline: Long,
): HttpResponse<ByteArray> {
    val built = request.header("Accept", "application/json").timeout(Duration.ofNanos(remainingNanos(deadline))).build()
    val future =
        client.sendAsync(
            built,
            HttpResponse.BodyHandlers.limiting(HttpResponse.BodyHandlers.ofByteArray(), MAX_RESPONSE_BYTES),
        )
    try {
        return future.get(remainingNanos(deadline), TimeUnit.NANOSECONDS)
    } catch (failure: ExecutionException) {
        throw failure.cause as? Exception ?: IOException("reward request failed", failure)
    } finally {
        future.cancel(true)
    }
}

private fun jsonObject(response: HttpResponse<ByteArray>): JsonNode {
    if (response.statusCode() != HttpURLConnection.HTTP_OK) throw RewardHttpException(response.statusCode())
    val contentType =
        response
            .headers()
            .firstValue("Content-Type")
            .orElse("")
            .substringBefore(';')
            .trim()
    check(contentType.equals("application/json", ignoreCase = true))
    return strictMapper.readTree(response.body()).also { check(it.isObject) }
}
