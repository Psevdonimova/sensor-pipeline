package de.tkalenko.processor;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.time.Duration;

@Configuration
public class KafkaConfig {

    @Value("${pipeline.topic-partitions}")
    private int partitions;

    @Bean
    NewTopic measurementsTopic() {
        return TopicBuilder.name("measurements").partitions(partitions).replicas(1).build();
    }

    @Bean
    NewTopic measurementsDeadLetterTopic() {
        return TopicBuilder.name("measurements-dlt").partitions(partitions).replicas(1).build();    }

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template,
                                     @Value("${pipeline.retry.interval}") Duration interval,
                                     @Value("${pipeline.retry.max-attempts}") long maxAttempts) {
        DefaultErrorHandler handler = new DefaultErrorHandler(
                new DeadLetterPublishingRecoverer(template),
                new FixedBackOff(interval.toMillis(), maxAttempts));
        handler.addNotRetryableExceptions(InvalidMeasurementException.class);
        return handler;
    }
}
