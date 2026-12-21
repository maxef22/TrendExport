package com.controlj.addon.trendprobe;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;

/**
 * Однократная миграция старого сырого архива trend_archive.sample в почасовой sample_hour.
 * Аналоговые значения (value IS NOT NULL) сворачиваются по локальному часу, затем
 * HourlyCleaner строит итоговый ряд. Если в старой таблице были только такие строки,
 * таблица sample удаляется; если есть неконвертируемые (state/color), она остаётся.
 */
final class ArchiveMigrate {

    private ArchiveMigrate() {
    }

    private static final class Summary {
        long rawRows;
        int trends;
        long hourlyRows;
        long unconverted;
        boolean dropped;
    }

    static String migrate(Connection pg) throws SQLException {
        Summary s = new Summary();
        Boolean hasSample = tableExists(pg, "trend_archive.sample");
        if (hasSample == null || !hasSample.booleanValue()) {
            return "{\"ok\":true,\"message\":\"старой таблицы sample нет — мигрировать нечего\"}";
        }
        s.rawRows = scalar(pg, "SELECT count(*) FROM trend_archive.sample");
        if (s.rawRows == 0) {
            return "{\"ok\":true,\"message\":\"таблица sample пуста\"}";
        }
        s.unconverted = scalar(pg,
                "SELECT count(*) FROM trend_archive.sample WHERE value IS NULL");
        long existingHourly = scalar(pg,
                "SELECT count(*) FROM trend_archive.sample_hour h "
                        + "WHERE h.trend_id IN (SELECT DISTINCT trend_id FROM trend_archive.sample)");
        if (existingHourly > 0) {
            throw new SQLException("в sample_hour уже есть данные по этим трендам — "
                    + "миграцию нужно делать до запуска нового почасового сбора");
        }

        String zone = ZoneId.systemDefault().getId().replace("'", "''");
        String hourExpr = "date_trunc('hour', s.ts AT TIME ZONE '" + zone + "') AT TIME ZONE '" + zone + "'";
        String sql = "INSERT INTO trend_archive.sample_hour "
                + "(trend_id, hour, value, raw_value, raw_ts, samples, flags) "
                + "SELECT q.trend_id, q.hour, q.raw_value, q.raw_value, q.raw_ts, q.samples, 8 "
                + "FROM (SELECT s.trend_id, " + hourExpr + " AS hour, "
                + "(array_agg(s.value ORDER BY s.ts DESC))[1] AS raw_value, "
                + "max(s.ts) AS raw_ts, count(*)::int AS samples "
                + "FROM trend_archive.sample s WHERE s.value IS NOT NULL "
                + "GROUP BY s.trend_id, 2) q";
        try (Statement st = pg.createStatement()) {
            st.executeUpdate(sql);
        }
        pg.commit();

        List<Long> ids = new ArrayList<Long>();
        try (Statement st = pg.createStatement();
             ResultSet rs = st.executeQuery("SELECT DISTINCT trend_id FROM trend_archive.sample ORDER BY 1")) {
            while (rs.next()) {
                ids.add(rs.getLong(1));
            }
        }
        for (Long id : ids) {
            long h = HourlyCleaner.rebuild(pg, id.longValue());
            s.hourlyRows += h;
            s.trends++;
            pg.commit();
        }

        if (s.unconverted == 0L) {
            try (Statement st = pg.createStatement()) {
                st.execute("DROP TABLE trend_archive.sample CASCADE");
            }
            s.dropped = true;
            pg.commit();
        }

        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"ok\":true");
        sb.append(",\"rawRows\":").append(s.rawRows);
        sb.append(",\"trends\":").append(s.trends);
        sb.append(",\"hourlyRows\":").append(s.hourlyRows);
        sb.append(",\"unconverted\":").append(s.unconverted);
        sb.append(",\"dropped\":").append(s.dropped);
        if (!s.dropped) {
            sb.append(",\"warning\":").append(Json.q(
                    "в старой таблице есть строки без value (digital/color/NaN) — "
                            + "таблица sample оставлена, в почасовой архив они не перенесены"));
        }
        sb.append('}');
        return sb.toString();
    }

    private static Boolean tableExists(Connection pg, String qualified) throws SQLException {
        try (PreparedStatement ps = pg.prepareStatement("SELECT to_regclass(?)::text")) {
            ps.setString(1, qualified);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Boolean.FALSE;
                }
                return rs.getString(1) != null;
            }
        }
    }

    private static long scalar(Connection pg, String sql) throws SQLException {
        try (Statement st = pg.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
