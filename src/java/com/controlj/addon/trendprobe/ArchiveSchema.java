package com.controlj.addon.trendprobe;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Схема архива в PostgreSQL. Создаётся идемпотентно (CREATE ... IF NOT EXISTS).
 *
 * sample_hour — одна строка на час тренда (аналоговый нарастающий итог): сырое последнее
 * значение часа и исправленное значение с флагом. Сырые сэмплы в PostgreSQL не хранятся.
 * Старая таблица sample (версии до 0.13) остаётся до миграции через отдельное действие.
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
            "ALTER TABLE trend_archive.trend_meta ADD COLUMN IF NOT EXISTS site text",
            "ALTER TABLE trend_archive.trend_meta ADD COLUMN IF NOT EXISTS meter_group text",
            "ALTER TABLE trend_archive.trend_meta ADD COLUMN IF NOT EXISTS meter_group_name text",
            "ALTER TABLE trend_archive.trend_meta ADD COLUMN IF NOT EXISTS meter text",
            "CREATE TABLE IF NOT EXISTS trend_archive.sample_hour ("
                    + " trend_id bigint NOT NULL,"
                    + " hour timestamptz NOT NULL,"
                    + " value double precision,"
                    + " raw_value double precision,"
                    + " raw_ts timestamptz,"
                    + " samples integer NOT NULL DEFAULT 0,"
                    + " flags smallint NOT NULL DEFAULT 0,"
                    + " PRIMARY KEY (trend_id, hour))",
            "CREATE INDEX IF NOT EXISTS sample_hour_brin ON trend_archive.sample_hour USING brin (hour)",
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
}
