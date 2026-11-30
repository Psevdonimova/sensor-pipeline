package de.tkalenko.processor;

import java.time.Instant;

public record MinuteStats(String sensorId, Instant minuteStart, int count,
                          double min, double max, double avg) {
}
