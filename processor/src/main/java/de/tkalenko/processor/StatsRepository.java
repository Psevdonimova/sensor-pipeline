package de.tkalenko.processor;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;

@Repository
public class StatsRepository {

    private final JdbcClient jdbc;

    public StatsRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public List<MinuteStats> minuteStats(String sensorId, Instant since) {
        return jdbc.sql("""
                        SELECT sensor_id, minute_start, reading_count, min_value, max_value,
                               sum_value / reading_count AS avg_value
                        FROM sensor_minute_stats
                        WHERE sensor_id = :sensorId AND minute_start >= :since
                        ORDER BY minute_start DESC
                        """)
                .param("sensorId", sensorId)
                .param("since", Timestamp.from(since))
                .query((rs, rowNum) -> new MinuteStats(
                        rs.getString("sensor_id"),
                        rs.getTimestamp("minute_start").toInstant(),
                        rs.getInt("reading_count"),
                        rs.getDouble("min_value"),
                        rs.getDouble("max_value"),
                        rs.getDouble("avg_value")))
                .list();
    }

    public List<Alert> latestAlerts(int limit) {
        return jdbc.sql("""
                        SELECT id, sensor_id, value, threshold, measured_at
                        FROM alert ORDER BY measured_at DESC LIMIT :limit
                        """)
                .param("limit", limit)
                .query((rs, rowNum) -> new Alert(
                        rs.getLong("id"),
                        rs.getString("sensor_id"),
                        rs.getDouble("value"),
                        rs.getDouble("threshold"),
                        rs.getTimestamp("measured_at").toInstant()))
                .list();
    }
}
