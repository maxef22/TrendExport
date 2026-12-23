package com.controlj.addon.trendprobe;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * Пересчёт уже собранных почасовых рядов по сохранённым raw_value (без чтения WebCTRL).
 * Нужен после изменения правил чистки (например, фильтрации нулевых сырых значений).
 * Тренды с pending-строками (flags & 8) не пересчитываются: их дочитает ArchiveJob.
 */
final class ArchiveReclean {

    private ArchiveReclean() {
    }

    static String reclean(Connection pg) throws SQLException {
        Boolean has = tableExists(pg);
        if (has == null || !has.booleanValue()) {
            return "{\"ok\":true,\"message\":\"таблицы sample_hour ещё нет — пересчитывать нечего\"}";
        }
        List<Long> ids = new ArrayList<Long>();
        try (PreparedStatement ps = pg.prepareStatement(
                "SELECT DISTINCT h.trend_id FROM trend_archive.sample_hour h "
                        + "WHERE NOT EXISTS (SELECT 1 FROM trend_archive.sample_hour p "
                        + "WHERE p.trend_id = h.trend_id AND (p.flags & 8) <> 0) ORDER BY 1");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                ids.add(Long.valueOf(rs.getLong(1)));
            }
        }
        int pendingTrends = 0;
        try (PreparedStatement ps = pg.prepareStatement(
                "SELECT count(DISTINCT trend_id) FROM trend_archive.sample_hour WHERE (flags & 8) <> 0");
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                pendingTrends = rs.getInt(1);
            }
        }
        if (ids.isEmpty() && pendingTrends == 0) {
            return "{\"ok\":true,\"message\":\"в sample_hour нет строк для пересчёта\"}";
        }

        long hours = 0L;
        int trends = 0;
        for (Long id : ids) {
            hours += HourlyCleaner.rebuild(pg, id.longValue());
            trends++;
            pg.commit();
        }

        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"ok\":true");
        sb.append(",\"trends\":").append(trends);
        sb.append(",\"hours\":").append(hours);
        sb.append(",\"pendingTrends\":").append(pendingTrends);
        if (pendingTrends > 0) {
            sb.append(",\"warning\":").append(Json.q(
                    "тренды с pending (незавершённое чтение) пропущены: " + pendingTrends
                            + ". После продолжения сбора они пересчитаются автоматически."));
        }
        sb.append('}');
        return sb.toString();
    }

    private static Boolean tableExists(Connection pg) throws SQLException {
        try (PreparedStatement ps = pg.prepareStatement("SELECT to_regclass(?)::text")) {
            ps.setString(1, "trend_archive.sample_hour");
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Boolean.FALSE;
                }
                return rs.getString(1) != null;
            }
        }
    }
}
