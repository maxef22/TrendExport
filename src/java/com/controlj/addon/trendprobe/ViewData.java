package com.controlj.addon.trendprobe;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;

/**
 * Данные для страницы «Просмотр тренда»: список трендов с почасовым архивом и
 * потребление (разность накопленного значения) по часам/суткам/месяцам с флагами
 * обработанных участков.
 */
final class ViewData {

    private static final long HOUR_MS = 3600_000L;

    private ViewData() {
    }

    /** Тренды, для которых уже есть почасовой ряд. */
    static String listTrends(Connection pg) throws SQLException {
        String sql = "SELECT m.persistent_id, COALESCE(m.name,''), COALESCE(m.path,''), "
                + "COALESCE(m.site,''), COALESCE(m.meter_group,''), COALESCE(m.meter_group_name,''), "
                + "COALESCE(m.meter,'') "
                + "FROM trend_archive.trend_meta m "
                + "WHERE EXISTS (SELECT 1 FROM trend_archive.sample_hour h WHERE h.trend_id = m.trend_id) "
                + "ORDER BY lower(COALESCE(m.site,'')), lower(COALESCE(m.meter_group,'')), "
                + "lower(COALESCE(m.meter,'')), lower(COALESCE(m.name,''))";
        StringBuilder sb = new StringBuilder(4096);
        sb.append("{\"ok\":true,\"items\":[");
        try (PreparedStatement ps = pg.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {
            int i = 0;
            while (rs.next()) {
                if (i++ > 0) {
                    sb.append(',');
                }
                sb.append("{\"id\":").append(Json.q(rs.getString(1)));
                sb.append(",\"name\":").append(Json.q(rs.getString(2)));
                sb.append(",\"path\":").append(Json.q(rs.getString(3)));
                sb.append(",\"site\":").append(Json.q(rs.getString(4)));
                sb.append(",\"group\":").append(Json.q(rs.getString(5)));
                sb.append(",\"groupName\":").append(Json.q(rs.getString(6)));
                sb.append(",\"meter\":").append(Json.q(rs.getString(7)));
                sb.append('}');
            }
        }
        sb.append("]}");
        return sb.toString();
    }

    /**
     * Ряд потребления: разность соседних часовых значений, просуммированная по
     * часовым/суточным/месячным корзинам. from/to — epoch ms; 0 означает
     * соответствующую границу имеющихся данных.
     */
    static String series(Connection pg, String persistentId, long from, long to,
                         String bucketReq) throws SQLException {
        if (persistentId == null || persistentId.trim().isEmpty()) {
            return "{\"ok\":false,\"error\":\"не задан тренд\"}";
        }
        String id = persistentId.trim();
        long trendId = -1;
        String name = "";
        String path = "";
        String site = "";
        String group = "";
        String groupName = "";
        String meter = "";
        try (PreparedStatement ps = pg.prepareStatement(
                "SELECT trend_id, COALESCE(name,''), COALESCE(path,''), COALESCE(site,''), "
                        + "COALESCE(meter_group,''), COALESCE(meter_group_name,''), COALESCE(meter,'') "
                        + "FROM trend_archive.trend_meta WHERE persistent_id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    trendId = rs.getLong(1);
                    name = rs.getString(2);
                    path = rs.getString(3);
                    site = rs.getString(4);
                    group = rs.getString(5);
                    groupName = rs.getString(6);
                    meter = rs.getString(7);
                }
            }
        }
        if (trendId < 0) {
            return "{\"ok\":false,\"error\":\"тренд не найден в архиве\"}";
        }

        Timestamp minTs = null;
        Timestamp maxTs = null;
        try (PreparedStatement ps = pg.prepareStatement(
                "SELECT min(hour), max(hour) FROM trend_archive.sample_hour WHERE trend_id = ?")) {
            ps.setLong(1, trendId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    minTs = rs.getTimestamp(1);
                    maxTs = rs.getTimestamp(2);
                }
            }
        }
        if (minTs == null || maxTs == null) {
            return "{\"ok\":false,\"error\":\"в архиве нет почасовых данных по этому тренду\"}";
        }
        long minMs = minTs.getTime();
        long maxMs = maxTs.getTime();
        long useFrom = from > 0 ? from : minMs;
        long useTo = to > 0 ? to : maxMs;
        if (useTo < useFrom) {
            return "{\"ok\":false,\"error\":\"to < from\"}";
        }

        ZoneId zone = ZoneId.systemDefault();
        String bucketReqL = bucketReq == null ? "" : bucketReq.trim().toLowerCase();
        String bucket;
        if ("hour".equals(bucketReqL) || "day".equals(bucketReqL) || "month".equals(bucketReqL)) {
            bucket = bucketReqL;
        } else {
            long dur = useTo - useFrom;
            if (dur <= 31L * 86_400_000L) {
                bucket = "hour";
            } else if (dur <= 730L * 86_400_000L) {
                bucket = "day";
            } else {
                bucket = "month";
            }
        }

        ZonedDateTime startB = align(Instant.ofEpochMilli(useFrom).atZone(zone), bucket);
        ZonedDateTime endB = align(Instant.ofEpochMilli(useTo).atZone(zone), bucket);
        if (endB.isBefore(startB)) {
            endB = startB;
        }

        List<long[]> buckets = new ArrayList<long[]>();
        ZonedDateTime cur = startB;
        int guard = 0;
        while (!cur.isAfter(endB) && guard++ < 100000) {
            ZonedDateTime next = addBucket(cur, bucket);
            buckets.add(new long[]{cur.toInstant().toEpochMilli(), next.toInstant().toEpochMilli()});
            cur = next;
        }
        if (buckets.size() > 6000) {
            return "{\"ok\":false,\"error\":" + Json.q("слишком много точек на графике ("
                    + buckets.size() + "); выберите шаг крупнее или период короче") + "}";
        }

        int n = buckets.size();
        double[] sums = new double[n];
        boolean[] hasDelta = new boolean[n];
        int[] bucketFlags = new int[n];
        int[] hourCounts = new int[n];
        Double[] endValues = new Double[n];
        int[] anomalyTotals = new int[n];
        List<List<Anom>> anomalies = new ArrayList<List<Anom>>(n);
        for (int i = 0; i < n; i++) {
            anomalies.add(new ArrayList<Anom>());
        }
        final int maxAnomalies = 8;

        long startMs = buckets.get(0)[0];
        long endExclusive = buckets.get(n - 1)[1];
        long lower = startMs - HOUR_MS;

        int summaryHours = 0;
        int summaryGaps = 0;
        int summaryDips = 0;
        int summarySpikes = 0;
        int summaryPending = 0;

        String q = "SELECT hour, value, raw_value, flags FROM trend_archive.sample_hour "
                + "WHERE trend_id = ? AND hour >= ? AND hour < ? ORDER BY hour";
        try (PreparedStatement ps = pg.prepareStatement(q)) {
            ps.setLong(1, trendId);
            ps.setTimestamp(2, new Timestamp(lower));
            ps.setTimestamp(3, new Timestamp(endExclusive));
            try (ResultSet rs = ps.executeQuery()) {
                boolean prevSet = false;
                long prevHour = 0;
                Double prevValue = null;
                int bi = 0;
                while (rs.next()) {
                    long h = rs.getTimestamp(1).getTime();
                    double dv = rs.getDouble(2);
                    Double v = rs.wasNull() ? null : Double.valueOf(dv);
                    double dr = rs.getDouble(3);
                    Double raw = rs.wasNull() ? null : Double.valueOf(dr);
                    int fl = rs.getInt(4);

                    if (h >= startMs) {
                        while (bi + 1 < n && h >= buckets.get(bi)[1]) {
                            bi++;
                        }
                        if (bi < n && h >= buckets.get(bi)[0] && h < buckets.get(bi)[1]) {
                            summaryHours++;
                            if ((fl & 1) != 0) summaryGaps++;
                            if ((fl & 2) != 0) summaryDips++;
                            if ((fl & 4) != 0) summarySpikes++;
                            if ((fl & 8) != 0) summaryPending++;
                            hourCounts[bi]++;
                            bucketFlags[bi] |= fl;
                            if (fl != 0) {
                                anomalyTotals[bi]++;
                                if (anomalies.get(bi).size() < maxAnomalies) {
                                    anomalies.get(bi).add(new Anom(h, v, raw, fl));
                                }
                            }
                            if (prevSet && h - prevHour == HOUR_MS && v != null && prevValue != null) {
                                sums[bi] += v.doubleValue() - prevValue.doubleValue();
                                hasDelta[bi] = true;
                            }
                            if (v != null) {
                                endValues[bi] = v;
                            }
                        }
                    }
                    prevSet = v != null;
                    prevHour = h;
                    prevValue = v;
                }
            }
        }

        StringBuilder sb = new StringBuilder(8192);
        sb.append("{\"ok\":true");
        sb.append(",\"id\":").append(Json.q(id));
        sb.append(",\"name\":").append(Json.q(name));
        sb.append(",\"path\":").append(Json.q(path));
        sb.append(",\"site\":").append(Json.q(site));
        sb.append(",\"group\":").append(Json.q(group));
        sb.append(",\"groupName\":").append(Json.q(groupName));
        sb.append(",\"meter\":").append(Json.q(meter));
        sb.append(",\"bucket\":").append(Json.q(bucket));
        sb.append(",\"tz\":").append(Json.q(zone.getId()));
        sb.append(",\"from\":").append(buckets.get(0)[0]);
        sb.append(",\"to\":").append(endExclusive);
        sb.append(",\"dataFrom\":").append(minMs);
        sb.append(",\"dataTo\":").append(maxMs);
        sb.append(",\"hours\":").append(summaryHours);
        sb.append(",\"gaps\":").append(summaryGaps);
        sb.append(",\"dips\":").append(summaryDips);
        sb.append(",\"spikes\":").append(summarySpikes);
        sb.append(",\"pending\":").append(summaryPending);
        sb.append(",\"points\":[");
        for (int i = 0; i < n; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"t\":").append(buckets.get(i)[0]);
            sb.append(",\"te\":").append(buckets.get(i)[1]);
            if (hasDelta[i]) {
                sb.append(",\"v\":").append(sums[i]);
            } else {
                sb.append(",\"v\":null");
            }
            if (endValues[i] != null) {
                sb.append(",\"cv\":").append(endValues[i].doubleValue());
            } else {
                sb.append(",\"cv\":null");
            }
            sb.append(",\"f\":").append(bucketFlags[i]);
            sb.append(",\"n\":").append(hourCounts[i]);
            if (!anomalies.get(i).isEmpty()) {
                sb.append(",\"a\":[");
                List<Anom> list = anomalies.get(i);
                for (int j = 0; j < list.size(); j++) {
                    if (j > 0) {
                        sb.append(',');
                    }
                    Anom a = list.get(j);
                    sb.append("{\"t\":").append(a.hour).append(",\"f\":").append(a.flags);
                    if (a.raw != null) {
                        sb.append(",\"r\":").append(a.raw.doubleValue());
                    } else {
                        sb.append(",\"r\":null");
                    }
                    if (a.value != null) {
                        sb.append(",\"v\":").append(a.value.doubleValue());
                    } else {
                        sb.append(",\"v\":null");
                    }
                    sb.append('}');
                }
                sb.append("],\"an\":").append(anomalyTotals[i]);
            }
            sb.append('}');
        }
        sb.append("]}");
        return sb.toString();
    }

    private static final class Anom {
        final long hour;
        final Double value;
        final Double raw;
        final int flags;

        Anom(long hour, Double value, Double raw, int flags) {
            this.hour = hour;
            this.value = value;
            this.raw = raw;
            this.flags = flags;
        }
    }

    private static ZonedDateTime align(ZonedDateTime t, String bucket) {
        if ("hour".equals(bucket)) {
            return t.truncatedTo(ChronoUnit.HOURS);
        }
        if ("day".equals(bucket)) {
            return t.truncatedTo(ChronoUnit.DAYS);
        }
        return t.withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS);
    }

    private static ZonedDateTime addBucket(ZonedDateTime t, String bucket) {
        if ("hour".equals(bucket)) {
            return t.plusHours(1);
        }
        if ("day".equals(bucket)) {
            return t.plusDays(1);
        }
        return t.plusMonths(1);
    }
}
