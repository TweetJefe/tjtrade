package com.tj.matchingengine.messaging.outbox;

import com.tj.common.event.MatchingResults;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Clock;
import java.util.Map;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
public class MatchingResultOutboxConfiguration {

    @Bean
    MatchingResultProducerFactory matchingResultProducerFactory(KafkaTemplate<String, Object> template,
            @Value("${tjtrade.kafka.namespace:tjtrade-local}") String namespace) {
        return new MatchingResultProducerFactory(template.getProducerFactory().getConfigurationProperties(), namespace);
    }

    @Bean
    Clock matchingResultClock() {
        return Clock.systemUTC();
    }

    @Bean
    NewTopic matchingResultsTopic(@Value("${tjtrade.kafka.result-partitions:3}") int partitions,
            @Value("${tjtrade.kafka.result-replicas:1}") int replicas) {
        if (partitions <= 0 || replicas <= 0 || replicas > Short.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid matching result topic topology");
        }

        return new NewTopic(MatchingResults.RESULTS, partitions, (short) replicas)
                .configs(Map.of("min.insync.replicas", Integer.toString(Math.min(2, replicas)),
                        "max.message.bytes", "1048576"));
    }
}
