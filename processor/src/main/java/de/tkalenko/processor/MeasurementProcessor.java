package de.tkalenko.processor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.temporal.ChronoUnit;

@Component
public class MeasurementProcessor {

    private final JdbcClient jdbc;
    private final MeasurementValidator validator;
    private final double alertThreshold;

    public MeasurementProcessor(JdbcClient jdbc, MeasurementValidator validator,
                                @Value("${pipeline.alert-threshold}") double alertThreshold) {
        this.jdbc = jdbc;
        this.validator = validator;
        this.alertThreshold = alertThreshold;
    }

    @KafkaListener(topics = "measurements")
    @Transactional
    public void process(Measurement m) {
        validator.validate(m);
        Timestamp measuredAt = Timestamp.from(m.measuredAt());

        int inserted = jdbc.sql("""
                        INSERT INTO raw_measurement (message_id, sensor_id, value, measured_at)
                            VALUES (:messageId, :sensorId, :value, :measuredAt)
                            ON CONFLICT (message_id) DO NOTHING
                        """)
                .param("messageId", m.messageId())
                .param("sensorId", m.sensorId())
                .param("value", m.value())
                .param("measuredAt", measuredAt)
                .update();

        if (inserted == 0) {
            return; // already processed: skip
        }

        jdbc.sql("""
                INSERT INTO sensor_minute_stats
                    (sensor_id, minute_start, reading_count, min_value, max_value, sum_value)
                VALUES (:sensorId, :minute, 1, :value, :value, :value)
                ON CONFLICT (sensor_id, minute_start) DO UPDATE SET
                    reading_count = sensor_minute_stats.reading_count + 1,
                    min_value = LEAST(sensor_minute_stats.min_value, EXCLUDED.min_value),
                    max_value = GREATEST(sensor_minute_stats.max_value, EXCLUDED.max_value),
                    sum_value = sensor_minute_stats.sum_value + EXCLUDED.sum_value
                """)
                .param("sensorId", m.sensorId())
                .param("minute", Timestamp.from(m.measuredAt().truncatedTo(ChronoUnit.MINUTES)))
                .param("value", m.value())
                .update();

        if (m.value() > alertThreshold) {
            jdbc.sql("""
                    INSERT INTO alert (sensor_id, value, threshold, measured_at)
                    VALUES (:sensorId, :value, :threshold, :measuredAt)
                    """)
                    .param("sensorId", m.sensorId())
                    .param("value", m.value())
                    .param("threshold", alertThreshold)
                    .param("measuredAt", measuredAt)
                    .update();
        }
    }
}
