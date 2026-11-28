package de.tkalenko.simulator;

import java.time.Instant;

public record Measurement(String sensorId, double value, Instant measuredAt) {
}
