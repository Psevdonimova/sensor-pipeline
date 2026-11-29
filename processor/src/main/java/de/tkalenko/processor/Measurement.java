package de.tkalenko.processor;

import java.time.Instant;

public record Measurement(String messageId, String sensorId, double value, Instant measuredAt) { }
