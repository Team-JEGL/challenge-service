package com.github.teamjegl.challenge.adapter

import com.github.teamjegl.challenge.application.CatalogQuery
import com.github.teamjegl.challenge.application.ChallengeFailure
import com.github.teamjegl.challenge.application.ChallengeStore
import com.github.teamjegl.challenge.application.CompletionEvent
import com.github.teamjegl.challenge.application.Failure
import com.github.teamjegl.challenge.application.HistoryQuery
import com.github.teamjegl.challenge.application.SystemProgress
import com.github.teamjegl.challenge.application.WriteRequest
import com.github.teamjegl.challenge.domain.Challenge
import com.github.teamjegl.challenge.domain.ChallengeStatus
import com.github.teamjegl.challenge.domain.Definition
import com.github.teamjegl.challenge.domain.Participation
import com.github.teamjegl.challenge.domain.Progress
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.ObjectMapper
import java.security.MessageDigest
import java.sql.ResultSet
import java.time.Instant
import java.time.ZoneOffset
import java.util.HexFormat
import java.util.UUID

class JdbcChallengeStore(
    private val jdbc: JdbcClient,
    private val tx: TransactionTemplate,
    private val json: ObjectMapper,
) : ChallengeStore {
    override fun <T : Any> transaction(block: () -> T): T = requireNotNull(tx.execute { block() })

    override fun <T : Any> idempotent(
        request: WriteRequest,
        type: Class<T>,
        block: () -> T,
    ): T =
        transaction {
            val user = request.userId
            val key = request.key
            val acquired =
                jdbc
                    .sql("select pg_try_advisory_xact_lock(hashtextextended(:scope, 0))")
                    .param("scope", "$user/$key")
                    .query(Boolean::class.java)
                    .single()
            if (!acquired) throw ChallengeFailure(Failure.IDEMPOTENCY_REQUEST_IN_PROGRESS)
            val fingerprint = fingerprint(request)
            val previous =
                jdbc
                    .sql("select fingerprint, response from idempotency_request where user_id = ? and request_key = ?")
                    .param(user)
                    .param(key)
                    .query { rs, _ -> rs.getString("fingerprint") to rs.getString("response") }
                    .optional()
            previous
                .map { (stored, body) ->
                    // A bare fingerprint is a row written before body digests; the caller re-checks those replays.
                    val legacy = request.body != null && stored == request.fingerprint
                    if (stored != fingerprint && !legacy) throw ChallengeFailure(Failure.IDEMPOTENCY_KEY_MISMATCH)
                    json.readValue(body, type)
                }.orElseGet {
                    block().also {
                        jdbc
                            .sql("insert into idempotency_request (user_id, request_key, fingerprint, response) values (?, ?, ?, ?::jsonb)")
                            .param(user)
                            .param(key)
                            .param(fingerprint)
                            .param(json.writeValueAsString(it))
                            .update()
                    }
                }
        }

    private fun fingerprint(request: WriteRequest): String =
        request.body?.let { body ->
            val digest = MessageDigest.getInstance("SHA-256").digest(json.writeValueAsBytes(body))
            "${request.fingerprint}/sha256:${HexFormat.of().formatHex(digest)}"
        } ?: request.fingerprint

    override fun challenge(
        id: UUID,
        forUpdate: Boolean,
    ): Challenge? =
        jdbc
            .sql(if (forUpdate) "select * from challenge where id = ? for update" else "select * from challenge where id = ?")
            .param(id)
            .query { rs, _ -> readChallenge(rs) }
            .optional()
            .orElse(null)

    override fun catalog(query: CatalogQuery): Pair<List<Challenge>, Long> {
        val (field, direction) = query.sort.split(',')
        val column = mapOf("startsAt" to "starts_at", "createdAt" to "created_at").getValue(field)
        require(direction in setOf("asc", "desc"))
        val items =
            jdbc
                .sql("select * from challenge where status = ? order by $column $direction nulls last, id $direction limit ? offset ?")
                .param(query.status.name)
                .param(query.size)
                .param(query.page.toLong() * query.size)
                .query { rs, _ -> readChallenge(rs) }
                .list()
        val total =
            jdbc
                .sql("select count(*) from challenge where status = ?")
                .param(query.status.name)
                .query(Long::class.javaObjectType)
                .single()
        return items to total
    }

    override fun insert(challenge: Challenge) {
        jdbc
            .sql(
                """
                insert into challenge (id, version, definition, status, starts_at, created_at, updated_at)
                values (?, ?, ?::jsonb, ?, ?, ?, ?)
                """.trimIndent(),
            ).param(challenge.challengeId)
            .param(challenge.version)
            .param(json.writeValueAsString(challenge.definition))
            .param(challenge.status.name)
            .param(
                challenge.definition.period.startsAt
                    ?.atOffset(ZoneOffset.UTC),
            ).param(challenge.createdAt.atOffset(ZoneOffset.UTC))
            .param(challenge.updatedAt.atOffset(ZoneOffset.UTC))
            .update()
    }

    override fun publish(
        id: UUID,
        now: Instant,
    ): Boolean =
        jdbc
            .sql("update challenge set status = 'PUBLISHED', updated_at = ? where id = ? and status = 'DRAFT'")
            .param(now.atOffset(ZoneOffset.UTC))
            .param(id)
            .update() == 1

    override fun participation(
        id: UUID,
        userId: UUID,
    ): Participation? =
        jdbc
            .sql("select * from participation where id = ? and user_id = ? for update")
            .param(id)
            .param(userId)
            .query { rs, _ -> readParticipation(rs) }
            .optional()
            .orElse(null)

    override fun history(query: HistoryQuery): List<Pair<Participation, Challenge>> {
        val after = query.after
        val anchor =
            after?.let {
                jdbc
                    .sql("select joined_at from participation where id = ? and user_id = ?")
                    .param(it)
                    .param(query.userId)
                    .query { rs, _ -> rs.getTimestamp(1).toInstant() }
                    .optional()
                    .orElseThrow {
                        ChallengeFailure(Failure.PAGINATION_CURSOR_INVALID)
                    }
            }
        val items = mutableListOf<Pair<Participation, Challenge>>()
        var cursor = after
        var joinedAt = anchor
        while (items.size < query.limit) {
            val batch = historyBatch(query.userId, cursor, joinedAt, query.limit)
            items +=
                batch.filter { (participation, challenge) ->
                    query.status == null || participation.status(challenge, query.now) == query.status
                }
            val last = batch.lastOrNull()?.first
            if (batch.size < query.limit || last == null) break
            cursor = last.participationId
            joinedAt = last.joinedAt
        }
        return items.take(query.limit)
    }

    private fun historyBatch(
        user: UUID,
        after: UUID?,
        joinedAt: Instant?,
        limit: Int,
    ): List<Pair<Participation, Challenge>> =
        jdbc
            .sql(
                """
                select p.*, c.id as definition_id, c.version, c.definition, c.status, c.created_at, c.updated_at
                from participation p join challenge c on c.id = p.challenge_id
                where p.user_id = :user and (cast(:after as uuid) is null or (p.joined_at, p.id) < (:joinedAt, :after))
                order by p.joined_at desc, p.id desc limit :limit
                """.trimIndent(),
            ).param("user", user)
            .param("after", after)
            .param("joinedAt", joinedAt?.atOffset(ZoneOffset.UTC))
            .param("limit", limit)
            .query { rs, _ -> readParticipation(rs) to readChallenge(rs, "definition_id") }
            .list()

    override fun findOrJoin(participation: Participation): Participation {
        jdbc
            .sql(
                """
                insert into participation (id, challenge_id, user_id, progress_target, joined_at)
                values (?, ?, ?, ?, ?) on conflict (challenge_id, user_id) do nothing
                """.trimIndent(),
            ).param(participation.participationId)
            .param(participation.challengeId)
            .param(participation.userId)
            .param(participation.progress?.target)
            .param(participation.joinedAt.atOffset(ZoneOffset.UTC))
            .update()
        return jdbc
            .sql("select * from participation where challenge_id = ? and user_id = ? for update")
            .param(participation.challengeId)
            .param(participation.userId)
            .query { rs, _ -> readParticipation(rs) }
            .single()
    }

    override fun save(participation: Participation) {
        jdbc
            .sql("update participation set progress_current = ?, completion_count = ?, last_completed_at = ? where id = ?")
            .param(participation.progress?.current ?: 0)
            .param(participation.completionCount)
            .param(participation.lastCompletedAt?.atOffset(ZoneOffset.UTC))
            .param(participation.participationId)
            .update()
    }

    override fun record(event: CompletionEvent) {
        val completion = event.completion
        val at = completion.completedAt.atOffset(ZoneOffset.UTC)
        jdbc
            .sql("insert into completion (id, participation_id, sequence, completed_at) values (?, ?, ?, ?)")
            .param(completion.completionId)
            .param(completion.participationId)
            .param(completion.completionSequence)
            .param(at)
            .update()
        jdbc
            .sql("insert into completion_outbox (id, participation_id, sequence, payload, created_at) values (?, ?, ?, ?::jsonb, ?)")
            .param(event.eventId)
            .param(completion.participationId)
            .param(completion.completionSequence)
            .param(json.writeValueAsString(completionEnvelope(event)))
            .param(at)
            .update()
    }

    override fun acceptEvent(
        event: SystemProgress,
        now: Instant,
    ): Boolean =
        jdbc
            .sql("insert into progress_inbox (event_id, challenge_id, user_id, created_at) values (?, ?, ?, ?) on conflict do nothing")
            .param(event.eventId)
            .param(event.challengeId)
            .param(event.userId)
            .param(now.atOffset(ZoneOffset.UTC))
            .update() == 1

    private fun readChallenge(
        rs: ResultSet,
        idColumn: String = "id",
    ): Challenge =
        Challenge(
            rs.getObject(idColumn, UUID::class.java),
            rs.getInt("version"),
            json.readValue(rs.getString("definition"), Definition::class.java),
            ChallengeStatus.valueOf(rs.getString("status")),
            rs.getTimestamp("created_at").toInstant(),
            rs.getTimestamp("updated_at").toInstant(),
        )

    private fun readParticipation(rs: ResultSet): Participation =
        Participation(
            rs.getObject("id", UUID::class.java),
            rs.getObject("challenge_id", UUID::class.java),
            rs.getObject("user_id", UUID::class.java),
            rs.getObject("progress_target", Int::class.javaObjectType)?.let { Progress(rs.getInt("progress_current"), it) },
            rs.getInt("completion_count"),
            rs.getTimestamp("joined_at").toInstant(),
            rs.getTimestamp("last_completed_at")?.toInstant(),
        )
}
