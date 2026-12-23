package com.github.teamjegl.challenge.adapter

import com.github.teamjegl.challenge.domain.isUuid7
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpMethod
import org.springframework.security.authorization.AuthorizationDecision
import org.springframework.security.authorization.AuthorizationManager
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.config.http.SessionCreationPolicy
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.security.oauth2.jwt.BadJwtException
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.security.oauth2.jwt.JwtIssuerValidator
import org.springframework.security.oauth2.jwt.JwtTypeValidator
import org.springframework.security.oauth2.jwt.JwtValidators
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder
import org.springframework.security.oauth2.server.resource.web.BearerTokenAuthenticationEntryPoint
import org.springframework.security.oauth2.server.resource.web.access.BearerTokenAccessDeniedHandler
import org.springframework.security.web.SecurityFilterChain
import org.springframework.security.web.access.intercept.RequestAuthorizationContext
import tools.jackson.databind.ObjectMapper
import java.time.Instant
import java.util.Base64

private const val READ = "challenge.participation:read"
private const val WRITE = "challenge.participation:write"
private const val MANAGE = "challenge:manage"

@Configuration(proxyBeanMethods = false)
class Security {
    @Bean
    fun decoder(
        @Value("\${challenge.jwt.issuer}") issuer: String,
        @Value("\${challenge.jwt.jwks}") jwks: String,
        json: ObjectMapper,
    ): JwtDecoder {
        val decoder =
            NimbusJwtDecoder
                .withJwkSetUri(jwks)
                .validateType(false)
                .jwsAlgorithm(SignatureAlgorithm.RS256)
                .build()
        val tokenType = JwtTypeValidator("JWT", "at+jwt", "application/at+jwt").apply { setAllowEmpty(true) }
        val base = JwtValidators.createDefaultWithValidators(JwtIssuerValidator(issuer), tokenType)
        decoder.setJwtValidator { jwt ->
            val result = base.validate(jwt)
            when {
                result.hasErrors() -> result
                "challenge-service" !in jwt.audience.orEmpty() -> invalidToken()
                jwt.expiresAt == null || jwt.issuedAt?.let { it <= Instant.now().plusSeconds(60) } != true -> invalidToken()
                else -> OAuth2TokenValidatorResult.success()
            }
        }
        return JwtDecoder { token ->
            val jwt = decoder.decode(token)
            val claims = json.readTree(Base64.getUrlDecoder().decode(token.split('.')[1]))
            if (!claims.path("aud").isArray) throw BadJwtException("User token audience must be an array")
            jwt
        }
    }

    @Bean
    fun filterChain(
        http: HttpSecurity,
        json: ObjectMapper,
    ): SecurityFilterChain {
        val entry = BearerTokenAuthenticationEntryPoint()
        val denied = BearerTokenAccessDeniedHandler()
        http
            .csrf { it.disable() }
            .sessionManagement { it.sessionCreationPolicy(SessionCreationPolicy.STATELESS) }
            .authorizeHttpRequests {
                it
                    .requestMatchers(HttpMethod.GET, "/api/v1/challenges", "/api/v1/challenges/*")
                    .permitAll()
                    .requestMatchers(
                        HttpMethod.POST,
                        "/api/v1/challenges",
                        "/api/v1/challenges/*/publish",
                        "/api/v1/challenges/*/progress",
                    ).access(userScope(MANAGE))
                    .requestMatchers(HttpMethod.GET, "/api/v1/admin/challenges/*")
                    .access(userScope(MANAGE))
                    .requestMatchers(HttpMethod.GET, "/api/v1/participations")
                    .access(userScope(READ))
                    .requestMatchers(HttpMethod.POST, "/api/v1/challenges/*/participations", "/api/v1/participations/*/completions")
                    .access(userScope(WRITE))
                    .anyRequest()
                    .denyAll()
            }.exceptionHandling {
                it.authenticationEntryPoint { request, response, exception ->
                    entry.commence(request, response, exception)
                    writeProblem(json, request, response, "AUTH_UNAUTHENTICATED")
                }
                it.accessDeniedHandler { request, response, exception ->
                    denied.handle(request, response, exception)
                    writeProblem(json, request, response, request.getAttribute("challenge.auth.failure") as? String ?: "AUTH_FORBIDDEN")
                }
            }.oauth2ResourceServer {
                it.jwt { }
                it.authenticationEntryPoint { request, response, exception ->
                    entry.commence(request, response, exception)
                    writeProblem(json, request, response, "AUTH_UNAUTHENTICATED")
                }
            }
        return http.build()
    }

    private fun userScope(scope: String): AuthorizationManager<RequestAuthorizationContext> =
        AuthorizationManager { auth, context ->
            val jwt = auth.get().principal as? Jwt
            val failure = authorizationFailure(jwt, scope)
            if (failure != null) context.request.setAttribute("challenge.auth.failure", failure)
            AuthorizationDecision(failure == null)
        }

    private fun authorizationFailure(
        jwt: Jwt?,
        scope: String,
    ): String? {
        val scopes = (jwt?.claims?.get("scope") as? String).orEmpty().split(' ')
        return when {
            scope !in scopes -> "AUTH_INSUFFICIENT_SCOPE"
            jwt == null || !isUser(jwt) -> "AUTH_FORBIDDEN"
            scope == MANAGE && !("mfa" in claimList(jwt, "amr")) -> "AUTH_MFA_REQUIRED"
            else -> null
        }
    }

    private fun isUser(jwt: Jwt): Boolean =
        jwt.subject?.let(::isUuid7) == true &&
            jwt.subject != jwt.claims["client_id"] &&
            jwt.claims["sid"] is String &&
            claimList(jwt, "roles").isNotEmpty()

    private fun claimList(
        jwt: Jwt,
        name: String,
    ): List<*> = (jwt.claims[name] as? List<*>).orEmpty()

    private fun invalidToken(): OAuth2TokenValidatorResult =
        OAuth2TokenValidatorResult.failure(OAuth2Error("invalid_token", "Token claims are invalid", null))
}

private fun writeProblem(
    json: ObjectMapper,
    request: HttpServletRequest,
    response: HttpServletResponse,
    code: String,
) {
    response.contentType = "application/problem+json"
    json.writeValue(response.outputStream, problem(request, response.status, code))
}
