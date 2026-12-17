package com.controlj.addon.trendprobe;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.YearMonth;
import java.time.ZoneOffset;

/**
 * Схема архива в PostgreSQL. Создаётся идемпотентно (CREATE ... IF NOT EXISTS).
 *
 * sample партиционируется по месяцам: партиция создаётся на лету под окно, которое пишем.
 * Так дешевле удалять старое (в будущем — DROP TABLE партиции) и меньше индекс.
 */
final class ArchiveSchema {

    static final String SCHEMA = "trend_archive";

    private static final String[] DDL = {
            "CREATE SCHEMA IF NOT EXISTS trend_archive",
            "CREATE TABLE IF NOT EXISTS trend_archive.trend_meta ("
                    + " trend_id bigserial PRIMARY KEY,"
                    + " persistent_id text NOT NULL UNIQUE,"
                    + " name text,"
                    + " path text,"
                    + " kind text,"
                    + " window_hours integer NOT NULL DEFAULT 24,"
                    + " retention_days integer NOT NULL DEFAULT 0,"
                    + " enabled boolean NOT NULL DEFAULT true,"
                    + " created_at timestamptz NOT NULL DEFAULT now())",
            "CREATE TABLE IF NOT EXISTS trend_archive.sample ("
                    + " trend_id bigint NOT NULL,"
                    + " ts timestamptz NOT NULL,"
                    + " value double precision,"
                    + " state boolean,"
                    + " color integer,"
                    + " quality smallint NOT NULL DEFAULT 0,"
                    + " PRIMARY KEY (trend_id, ts)"
                    + ") PARTITION BY RANGE (ts)",
            "CREATE INDEX IF NOT EXISTS sample_ts_brin ON trend_archive.sample USING brin (ts)",
            "CREATE TABLE IF NOT EXISTS trend_archive.sync_state ("
                    + " trend_id bigint PRIMARY KEY,"
                    + " last_ts timestamptz,"
                    + " updated_at timestamptz NOT NULL DEFAULT now())",
            "CREATE TABLE IF NOT EXISTS trend_archive.ingest_run ("
                    + " run_id bigserial PRIMARY KEY,"
                    + " trend_id bigint,"
                    + " started_at timestamptz NOT NULL DEFAULT now(),"
                    + " finished_at timestamptz,"
                    + " windows integer NOT NULL DEFAULT 0,"
                    + " rows_written bigint NOT NULL DEFAULT 0,"
                    + " status text,"
                    + " error text)"
    };

    private ArchiveSchema() {
    }

    static void ensure(Connection pg) throws SQLException {
        try (Statement st = pg.createStatement()) {
            for (String sql : DDL) {
                st.execute(sql);
            }
        }
    }

    /** Создаёт месячные партиции, покрывающие [fromMs; toMs]. */
    static void ensurePartitions(Connection pg, long fromMs, long toMs) throws SQLException {
        if (toMs < fromMs) {
            return;
        }
        YearMonth ym = YearMonth.from(Instant.ofEpochMilli(fromMs).atZone(ZoneOffset.UTC));
        YearMonth end = YearMonth.from(Instant.ofEpochMilli(toMs).atZone(ZoneOffset.UTC));
        try (Statement st = pg.createStatement()) {
            while (!ym.isAfter(end)) {
                String name = "sample_" + ym.getYear() + "_"
                        + (ym.getMonthValue() < 10 ? "0" : "") + ym.getMonthValue();
                String from = ym.atDay(1) + " 00:00:00+00";
                String to = ym.plusMonths(1).atDay(1) + " 00:00:00+00";
                st.execute("CREATE TABLE IF NOT EXISTS trend_archive." + name
                        + " PARTITION OF trend_archive.sample FOR VALUES FROM ('" + from + "') TO ('" + to + "')");
                ym = ym.plusMonths(1);
            }
        }
    }
}
