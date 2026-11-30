package de.tkalenko.processor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;
import software.amazon.awssdk.services.s3.S3Client;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api")
public class PipelineController {

    private final StatsRepository stats;
    private final S3Client s3;
    private final String bucket;

    public PipelineController(StatsRepository stats, S3Client s3,
                              @Value("${pipeline.archive.bucket}") String bucket) {
        this.stats = stats;
        this.s3 = s3;
        this.bucket = bucket;
    }

    @GetMapping("/sensors/{sensorId}/stats")
    public List<MinuteStats> stats(@PathVariable String sensorId,
                                   @RequestParam(defaultValue = "60") int minutes) {
        return stats.minuteStats(sensorId, Instant.now().minus(Duration.ofMinutes(minutes)));
    }

    @GetMapping("/alerts")
    public List<Alert> alerts(@RequestParam(defaultValue = "50") int limit) {
        return stats.latestAlerts(Math.min(limit, 500));
    }

    @GetMapping("/archive")
    public List<ArchivedFile> archive(@RequestParam(defaultValue = "raw/") String prefix) {
        return s3.listObjectsV2(request -> request.bucket(bucket).prefix(prefix))
                .contents().stream()
                .map(o -> new ArchivedFile(o.key(), o.size(), o.lastModified()))
                .toList();
    }
}
