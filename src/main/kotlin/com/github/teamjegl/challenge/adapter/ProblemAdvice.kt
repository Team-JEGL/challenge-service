package com.github.teamjegl.challenge.adapter

import com.github.teamjegl.challenge.application.ChallengeFailure
import jakarta.servlet.http.HttpServletRequest
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.http.ResponseEntity
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.web.bind.MissingRequestHeaderException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException
import java.time.DateTimeException
import java.util.Locale
import java.util.UUID

@RestControllerAdvice
class ProblemAdvice {
    @ExceptionHandler(ChallengeFailure::class)
    fun failed(
        error: ChallengeFailure,
        request: HttpServletRequest,
    ): ResponseEntity<Map<String, Any>> = response(request, error.failure.status, error.failure.name)

    @ExceptionHandler(
        IllegalArgumentException::class,
        DateTimeException::class,
        HttpMessageNotReadableException::class,
        MethodArgumentTypeMismatchException::class,
        MissingRequestHeaderException::class,
    )
    fun invalid(request: HttpServletRequest): ResponseEntity<Map<String, Any>> = response(request, 400, "VALIDATION_FAILED")

    private fun response(
        request: HttpServletRequest,
        status: Int,
        code: String,
    ): ResponseEntity<Map<String, Any>> {
        val builder = ResponseEntity.status(status).contentType(MediaType.APPLICATION_PROBLEM_JSON)
        // Admin responses depend on the caller, so failures vary like successes do.
        if (request.requestURI.startsWith("/api/v1/admin/")) builder.varyBy(HttpHeaders.AUTHORIZATION)
        return builder.body(problem(request, status, code))
    }
}

private val traceparentPattern = Regex("00-([0-9a-f]{32})-[0-9a-f]{16}-[0-9a-f]{2}")

fun problem(
    request: HttpServletRequest,
    status: Int,
    code: String,
): Map<String, Any> {
    val traceId =
        traceparentPattern
            .matchEntire(request.getHeader("traceparent").orEmpty())
            ?.groupValues
            ?.get(1)
            ?.takeUnless { it.all { digit -> digit == '0' } } ?: UUID.randomUUID().toString().replace("-", "")
    val words = code.lowercase(Locale.ROOT).split('_')
    return mapOf(
        "type" to "urn:team-jegl:problem:" + words.joinToString("-"),
        "title" to words.joinToString(" ").replaceFirstChar { it.titlecase(Locale.ROOT) },
        "status" to status,
        "instance" to request.requestURI,
        "code" to code,
        "traceId" to traceId,
    )
}
