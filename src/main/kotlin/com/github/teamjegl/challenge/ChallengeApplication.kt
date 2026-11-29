package com.github.teamjegl.challenge

import com.github.teamjegl.challenge.adapter.CompletionRelay
import com.github.teamjegl.challenge.adapter.JdbcChallengeStore
import com.github.teamjegl.challenge.application.ChallengeService
import com.github.teamjegl.challenge.application.ChallengeStore
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.ObjectMapper
import java.time.Clock

@SpringBootApplication(proxyBeanMethods = false)
@EnableScheduling
class ChallengeApplication {
    @Bean
    fun store(
        jdbc: JdbcClient,
        tx: TransactionTemplate,
        json: ObjectMapper,
    ): ChallengeStore = JdbcChallengeStore(jdbc, tx, json)

    @Bean
    fun challengeService(store: ChallengeStore): ChallengeService = ChallengeService(store, Clock.systemUTC())

    @Bean
    @ConditionalOnProperty(name = ["challenge.outbox.enabled"], havingValue = "true", matchIfMissing = true)
    fun completionRelay(
        jdbc: JdbcClient,
        tx: TransactionTemplate,
        kafka: KafkaTemplate<String, String>,
    ): CompletionRelay = CompletionRelay(jdbc, tx, kafka)
}

@Suppress("SpreadOperator")
fun main(args: Array<String>) {
    runApplication<ChallengeApplication>(*args)
}
