package de.tkalenko.processor;

import java.time.Instant;

public record Alert(long id, String sensorId, double value, double threshold, Instant measuredAt) {
}
