package de.tkalenko.simulator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Random;
import java.util.UUID;

@Component
public class SensorSimulator {

    private final KafkaTemplate<String, Measurement> kafka;
    private final int sensorCount;
    private final Random random = new Random();
    private static final Logger log = LoggerFactory.getLogger(SensorSimulator.class);

    public SensorSimulator(KafkaTemplate<String, Measurement> kafka,
                           @Value("${simulator.sensor-count:10}") int sensorCount) {
        this.kafka = kafka;
        this.sensorCount = sensorCount;
    }

    @Scheduled(fixedRate = 1000)
    public void sendMeasurements() {
        for (int i = 1; i <= sensorCount; i++) {
            String sensorId = "sensor-%02d".formatted(i);
            kafka.send("measurements", sensorId, new Measurement(UUID.randomUUID().toString(), sensorId, nextValue(), Instant.now()))
                    .whenComplete((result, error) -> {
                        if (error != null) {
                            log.warn("Could not send measurement for {}", sensorId, error);
                        }
                    });        }
    }

    private double nextValue() {
        double r = random.nextDouble();
        if (r < 0.01) {
            return 40 + random.nextDouble() * 5;   // spike
        }
        if (r < 0.015) {
            return -999;                            // broken sensor
        }
        return 21 + random.nextGaussian() * 1.5;   // normal room temperature
    }
}