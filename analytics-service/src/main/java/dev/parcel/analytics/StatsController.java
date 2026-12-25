package dev.parcel.analytics;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class StatsController {
    public record Stats(long total, long delivered, long delayed, Double avgHoursEarly) {}

    private final JdbcClient db;

    public StatsController(JdbcClient db) {
        this.db = db;
    }

    @GetMapping("/stats")
    public Stats stats() {
        return db.sql("""
                select count(*),
                       count(delivered_at),
                       count(*) filter (where coalesce(delivered_at, now()) > expected_delivery_at),
                       avg(extract(epoch from expected_delivery_at - delivered_at) / 3600)
                from parcel_summary""")
                .query((rs, n) -> new Stats(rs.getLong(1), rs.getLong(2), rs.getLong(3),
                        rs.getObject(4) == null ? null : rs.getDouble(4)))
                .single();
    }
}
