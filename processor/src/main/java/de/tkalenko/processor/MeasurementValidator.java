package de.tkalenko.processor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class MeasurementValidator {

    private final double minValue;
    private final double maxValue;

    public MeasurementValidator(@Value("${pipeline.validation.min-value}") double minValue,
                                @Value("${pipeline.validation.max-value}") double maxValue) {
        this.minValue = minValue;
        this.maxValue = maxValue;
    }

    public void validate(Measurement m) {
        if (m.sensorId() == null || m.sensorId().isBlank()) {
            throw new InvalidMeasurementException("Missing sensor ID");
        }
        if (m.measuredAt() == null) {
            throw new InvalidMeasurementException("Missing timestamp for " + m.sensorId());
        }
        if (m.value() < minValue || m.value() > maxValue) {
            throw new InvalidMeasurementException("Implausible value " + m.value() + " from " + m.sensorId());
        }
    }
}
