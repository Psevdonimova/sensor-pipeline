package de.tkalenko.processor;

import java.time.Instant;

public record ArchivedFile(String key, long sizeBytes, Instant lastModified) {
}
