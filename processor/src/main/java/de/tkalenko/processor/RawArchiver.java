package de.tkalenko.processor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.zip.GZIPOutputStream;

@Component
public class RawArchiver {

    private static final DateTimeFormatter KEY_FORMAT =
            DateTimeFormatter.ofPattern("yyyy/MM/dd/HH-mm").withZone(ZoneOffset.UTC);

    private final JdbcClient jdbc;
    private final S3Client s3;
    private final String bucket;
    private final Duration window;

    public RawArchiver(JdbcClient jdbc, S3Client s3,
                       @Value("${pipeline.archive.bucket}") String bucket,
                       @Value("${pipeline.archive.window}") Duration window) {
        this.jdbc = jdbc;
        this.s3 = s3;
        this.bucket = bucket;
        this.window = window;
    }

    @Scheduled(fixedDelayString = "${pipeline.archive.check-interval}")
    @Transactional
    public void archiveClosedWindows() {
        archiveBefore(windowStart(Instant.now()));
    }

    @Transactional
    public int archiveBefore(Instant cutoff) {
        List<RawRow> rows = jdbc.sql("""
                        SELECT id, sensor_id, value, measured_at FROM raw_measurement
                        WHERE measured_at < :cutoff ORDER BY measured_at, id
                        """)
                .param("cutoff", Timestamp.from(cutoff))
                .query((rs, rowNum) -> new RawRow(rs.getLong("id"), rs.getString("sensor_id"),
                        rs.getDouble("value"), rs.getTimestamp("measured_at").toInstant()))
                .list();

        Map<Instant, List<RawRow>> byWindow = rows.stream()
                .collect(Collectors.groupingBy(row -> windowStart(row.measuredAt()),
                        TreeMap::new, Collectors.toList()));

        byWindow.forEach((start, windowRows) -> {
            String key = "raw/" + KEY_FORMAT.format(start) + "_" + windowRows.get(0).id() + ".csv.gz";
            s3.putObject(request -> request.bucket(bucket).key(key).contentType("application/gzip"),
                    RequestBody.fromBytes(toGzippedCsv(windowRows)));
            jdbc.sql("DELETE FROM raw_measurement WHERE id IN (:ids)")
                    .param("ids", windowRows.stream().map(RawRow::id).toList())
                    .update();
        });
        return byWindow.size();
    }

    Instant windowStart(Instant time) {
        long seconds = window.getSeconds();
        return Instant.ofEpochSecond(time.getEpochSecond() - Math.floorMod(time.getEpochSecond(), seconds));
    }

    private byte[] toGzippedCsv(List<RawRow> rows) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (Writer writer = new OutputStreamWriter(new GZIPOutputStream(bytes), StandardCharsets.UTF_8)) {
            writer.write("sensor_id,value,measured_at\n");
            for (RawRow row : rows) {
                writer.write(row.sensorId() + "," + row.value() + "," + row.measuredAt() + "\n");
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    record RawRow(long id, String sensorId, double value, Instant measuredAt) {
    }
}
