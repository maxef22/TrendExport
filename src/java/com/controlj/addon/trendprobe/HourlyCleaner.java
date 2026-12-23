package com.controlj.addon.trendprobe;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Чистка и заполнение почасового ряда для аналогового нарастающего итога.
 *
 * На входе — часовые строки с ручными raw_value/raw_ts/samples>0. На выходе — плотный
 * ряд с первого по последний час: факт, исправленные провалы/выбросы и заполненные
 * интерполяцией пробелы. Флаги:
 *   0 — факт, 1 — заполненный пробел, 2 — исправлен провал, 4 — исправлен выброс.
 *
 * Выбросы ищутся по приростам: медиана положительных часовых приростов x SPIKE_FACTOR.
 * Первое положительное значение — только база (счётчик мог быть прочитан не с нуля),
 * поэтому оно не проверяется на выброс. Провал — любое уменьшение относительно последнего
 * принятого значения (сброс счётчика пока не обрабатывается).
 *
 * Нулевые и отрицательные сырые значения не считаются показанием счётчика. До первого
 * положительного значения они отбрасываются, после — исправляются как провал. Нулевое
 * потребление (значение часа равно предыдущему) ошибкой не считается.
 */
final class HourlyCleaner {

    static final int F_GAP = 1;
    static final int F_DIP = 2;
    static final int F_SPIKE = 4;
    static final int F_PENDING = 8;

    static final long HOUR_MS = 3600_000L;
    /** Коэффициент к медиане положительных часовых приростов. */
    static final double SPIKE_FACTOR = 10.0;

    private static final class Raw {
        long hour;
        long rawTs;
        double value;
        int samples;
        int flags;
    }

    private HourlyCleaner() {
    }

    /** Есть ли в ряду тренда необработанные (pending) строки после прерванного чтения. */
    static boolean hasPending(Connection pg, long trendId) throws SQLException {
        try (PreparedStatement ps = pg.prepareStatement(
                "SELECT 1 FROM trend_archive.sample_hour WHERE trend_id = ? AND (flags & 8) <> 0 LIMIT 1")) {
            ps.setLong(1, trendId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /** Пересобирает почасовой ряд тренда и возвращает число итоговых часовых строк. */
    static long rebuild(Connection pg, long trendId) throws SQLException {
        return rebuild(pg, trendId, null);
    }

    /**
     * То же, но при непустом stats заполняет [0] число заполненных пробелов,
     * [1] исправленных провалов, [2] исправленных выбросов.
     */
    static long rebuild(Connection pg, long trendId, int[] stats) throws SQLException {
        List<Raw> raw = loadRaw(pg, trendId);
        if (raw.isEmpty()) {
            return 0L;
        }
        Collections.sort(raw, new java.util.Comparator<Raw>() {
            @Override
            public int compare(Raw a, Raw b) {
                return Long.compare(a.hour, b.hour);
            }
        });

        double threshold = spikeThreshold(raw);
        int n = raw.size();
        int[] flags = new int[n];
        boolean hasValid = false;
        double lastValid = 0.0;
        long lastValidHour = 0L;
        for (int i = 0; i < n; i++) {
            Raw r = raw.get(i);
            if (!(r.value > 0.0)) {
                // Ноль/отрицательное/NaN — не показание нарастающего итога.
                flags[i] = hasValid ? F_DIP : F_GAP;
                continue;
            }
            if (!hasValid) {
                flags[i] = 0;
                lastValid = r.value;
                lastValidHour = r.hour;
                hasValid = true;
                continue;
            }
            if (r.value < lastValid) {
                flags[i] = F_DIP;
                continue;
            }
            double hours = (r.hour - lastValidHour) / (double) HOUR_MS;
            if (threshold > 0 && hours > 0 && (r.value - lastValid) > threshold * hours) {
                flags[i] = F_SPIKE;
                continue;
            }
            flags[i] = 0;
            lastValid = r.value;
            lastValidHour = r.hour;
        }

        Map<Long, Raw> rawByHour = new TreeMap<Long, Raw>();
        TreeMap<Long, Double> anchors = new TreeMap<Long, Double>();
        for (int i = 0; i < n; i++) {
            Raw r = raw.get(i);
            r.flags = flags[i];
            rawByHour.put(r.hour, r);
            if (r.flags == 0) {
                anchors.put(r.hour, r.value);
            }
        }

        // Ведущие нулевые часы — недействительные показания; ряд начинаем с первого
        // валидного (положительного) значения. Если валидных значений нет вообще,
        // цикл ниже не создаст строк, и старый ряд тренда будет удалён.
        long start = raw.get(0).hour;
        for (int i = 0; i < n; i++) {
            if (flags[i] == 0) {
                start = raw.get(i).hour;
                break;
            }
        }
        long end = raw.get(n - 1).hour;

        // Считаем итоговые строки в список, затем заменяем ими ряд тренда целиком.
        List<Out> out = new ArrayList<Out>();
        for (long h = start; h <= end; h += HOUR_MS) {
            Raw r = rawByHour.get(h);
            Out o = new Out();
            o.hour = h;
            if (r != null && r.flags == 0) {
                o.value = r.value;
                o.rawValue = r.value;
                o.rawTs = r.rawTs;
                o.samples = r.samples;
                o.flags = 0;
                out.add(o);
                continue;
            }
            if (r != null) {
                o.rawValue = r.value;
                o.rawTs = r.rawTs;
                o.samples = r.samples;
                o.flags = r.flags != 0 ? r.flags : F_GAP;
            } else {
                o.flags = F_GAP;
            }
            Map.Entry<Long, Double> prev = anchors.floorEntry(h - 1L);
            Map.Entry<Long, Double> next = anchors.ceilingEntry(h + 1L);
            if (prev != null && next != null && next.getKey() > prev.getKey()) {
                double ratio = (double) (h - prev.getKey()) / (double) (next.getKey() - prev.getKey());
                o.value = prev.getValue() + (next.getValue() - prev.getValue()) * ratio;
            } else if (prev != null) {
                // Хвост без правой опоры (обрыв/провал в конце): держим последнее валидное.
                o.value = prev.getValue();
            } else if (next != null) {
                o.value = next.getValue();
            } else {
                continue;
            }
            out.add(o);
        }

        if (stats != null) {
            int gaps = 0;
            int dips = 0;
            int spikes = 0;
            for (Out o : out) {
                if (o.flags == F_GAP) {
                    gaps++;
                } else if (o.flags == F_DIP) {
                    dips++;
                } else if (o.flags == F_SPIKE) {
                    spikes++;
                }
            }
            stats[0] = gaps;
            stats[1] = dips;
            stats[2] = spikes;
        }
        try (PreparedStatement del = pg.prepareStatement(
                "DELETE FROM trend_archive.sample_hour WHERE trend_id = ?")) {
            del.setLong(1, trendId);
            del.executeUpdate();
        }

        String ins = "INSERT INTO trend_archive.sample_hour "
                + "(trend_id, hour, value, raw_value, raw_ts, samples, flags) VALUES (?,?,?,?,?,?,?)";
        try (PreparedStatement ps = pg.prepareStatement(ins)) {
            int batch = 0;
            for (Out o : out) {
                ps.setLong(1, trendId);
                ps.setTimestamp(2, new Timestamp(o.hour));
                ps.setDouble(3, o.value);
                if (o.rawValue != null) {
                    ps.setDouble(4, o.rawValue);
                } else {
                    ps.setNull(4, Types.DOUBLE);
                }
                if (o.rawTs > 0) {
                    ps.setTimestamp(5, new Timestamp(o.rawTs));
                } else {
                    ps.setNull(5, Types.TIMESTAMP);
                }
                ps.setInt(6, o.samples);
                ps.setInt(7, o.flags);
                ps.addBatch();
                if (++batch >= 500) {
                    ps.executeBatch();
                    batch = 0;
                }
            }
            if (batch > 0) {
                ps.executeBatch();
            }
        }
        return out.size();
    }

    private static final class Out {
        long hour;
        double value;
        Double rawValue;
        long rawTs;
        int samples;
        int flags;
    }

    private static List<Raw> loadRaw(Connection pg, long trendId) throws SQLException {
        List<Raw> out = new ArrayList<Raw>();
        String sql = "SELECT hour, raw_value, raw_ts, samples FROM trend_archive.sample_hour "
                + "WHERE trend_id = ? AND samples > 0 AND raw_value IS NOT NULL ORDER BY hour";
        try (PreparedStatement ps = pg.prepareStatement(sql)) {
            ps.setLong(1, trendId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Raw r = new Raw();
                    r.hour = rs.getTimestamp(1).getTime();
                    r.value = rs.getDouble(2);
                    Timestamp ts = rs.getTimestamp(3);
                    r.rawTs = ts == null ? 0L : ts.getTime();
                    r.samples = rs.getInt(4);
                    out.add(r);
                }
            }
        }
        return out;
    }

    /** Медиана положительных приростов на час по валидным (положительным) значениям. */
    private static double spikeThreshold(List<Raw> raw) {
        List<Double> rates = new ArrayList<Double>();
        Raw prev = null;
        for (Raw r : raw) {
            if (!(r.value > 0.0)) {
                continue;
            }
            if (prev != null) {
                double dt = (r.hour - prev.hour) / (double) HOUR_MS;
                double dv = r.value - prev.value;
                if (dt > 0 && dv > 0) {
                    rates.add(dv / dt);
                }
            }
            prev = r;
        }
        if (rates.isEmpty()) {
            return 0.0;
        }
        Collections.sort(rates);
        int n = rates.size();
        double median = (n % 2 == 1) ? rates.get(n / 2)
                : (rates.get(n / 2 - 1) + rates.get(n / 2)) / 2.0;
        return median * SPIKE_FACTOR;
    }
}
