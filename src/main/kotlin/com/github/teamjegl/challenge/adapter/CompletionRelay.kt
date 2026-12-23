package com.github.teamjegl.challenge.adapter

import com.github.teamjegl.challenge.application.CompletionEvent
import com.github.teamjegl.challenge.domain.Reward
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.internals.RecordHeader
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import java.util.concurrent.TimeUnit

const val COMPLETION_TOPIC = "challenge.participation.events"
private const val ACK_TIMEOUT_SECONDS = 10L
private const val EVENT_TYPE = "challenge.participation.completed.v1"

// The v1 event carries every reward, hidden ones included, and never the hidden flag.
fun rewardJson(reward: Reward): Map<String, Any> =
    buildMap {
        put("kind", reward.kind.name)
        reward.amount?.let { put("amount", it) }
        reward.badgeId?.let { put("badgeId", it) }
    }

fun completionEnvelope(event: CompletionEvent): Map<String, Any> {
    val completion = event.completion
    val participationId = completion.participationId.toString()
    return buildMap {
        put("specversion", "1.0")
        put("id", event.eventId.toString())
        put("source", "/challenge-service")
        put("type", EVENT_TYPE)
        put("subject", "participation/$participationId")
        put("time", completion.completedAt.toString())
        put("datacontenttype", "application/json")
        put("dataschema", "urn:team-jegl:contracts:challenge-service:event:$EVENT_TYPE")
        put("partitionkey", participationId)
        event.cause?.let { put("causationid", it.toString()) }
        put(
            "data",
            mapOf(
                "participationId" to participationId,
                "challengeId" to event.challenge.challengeId.toString(),
                "challengeVersion" to event.challenge.version,
                "userId" to event.participation.userId.toString(),
                "completionId" to completion.completionId.toString(),
                "completionSequence" to completion.completionSequence,
                "progressMode" to event.challenge.definition.progressMode.name,
                "completedAt" to completion.completedAt.toString(),
                "rewards" to
                    event.challenge.definition.rewards
                        .map(::rewardJson),
            ),
        )
    }
}

class CompletionRelay(
    private val jdbc: JdbcClient,
    private val tx: TransactionTemplate,
    private val kafka: KafkaTemplate<String, String>,
) {
    @Scheduled(fixedDelayString = "\${challenge.outbox.delay-ms:1000}")
    fun sendNext() {
        tx.executeWithoutResult {
            val row =
                jdbc
                    .sql(
                        """
                        select id, participation_id, payload from completion_outbox pending
                        where published_at is null and not exists (
                            select 1 from completion_outbox earlier
                            where earlier.participation_id = pending.participation_id
                                and earlier.sequence < pending.sequence and earlier.published_at is null
                        )
                        order by created_at, id limit 1 for update skip locked
                        """.trimIndent(),
                    ).query { rs, _ ->
                        OutboxRow(rs.getObject("id", UUID::class.java), rs.getString("participation_id"), rs.getString("payload"))
                    }.optional()
            row.ifPresent {
                val record = ProducerRecord(COMPLETION_TOPIC, it.key, it.payload)
                record.headers().add(RecordHeader("content-type", "application/cloudevents+json; charset=UTF-8".toByteArray()))
                kafka.send(record).get(ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                jdbc.sql("update completion_outbox set published_at = now() where id = ?").param(it.id).update()
            }
        }
    }

    private data class OutboxRow(
        val id: UUID,
        val key: String,
        val payload: String,
    )
}
