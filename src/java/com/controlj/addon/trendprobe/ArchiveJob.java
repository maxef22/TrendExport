package com.controlj.addon.trendprobe;

import com.controlj.green.addonsupport.access.DirectAccess;
import com.controlj.green.addonsupport.access.FieldAccessFactory;
import com.controlj.green.addonsupport.access.Location;
import com.controlj.green.addonsupport.access.ReadAction;
import com.controlj.green.addonsupport.access.SystemAccess;
import com.controlj.green.addonsupport.access.SystemConnection;
import com.controlj.green.addonsupport.access.SystemTree;
import com.controlj.green.addonsupport.access.Tree;
import com.controlj.green.addonsupport.access.aspect.AnalogTrendSource;
import com.controlj.green.addonsupport.access.aspect.DigitalTrendSource;
import com.controlj.green.addonsupport.access.aspect.EquipmentColorTrendSource;
import com.controlj.green.addonsupport.access.aspect.TrendSource;
import com.controlj.green.addonsupport.access.trend.TrendAnalogSample;
import com.controlj.green.addonsupport.access.trend.TrendData;
import com.controlj.green.addonsupport.access.trend.TrendDigitalSample;
import com.controlj.green.addonsupport.access.trend.TrendEquipmentColorSample;
import com.controlj.green.addonsupport.access.trend.TrendProcessor;
import com.controlj.green.addonsupport.access.trend.TrendRange;
import com.controlj.green.addonsupport.access.trend.TrendRangeFactory;
import org.postgresql.PGConnection;
import org.postgresql.copy.CopyIn;
import org.postgresql.copy.CopyManager;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;

/**
 * Сборщик архива: читает включённые тренды из selected-trends.txt окнами и пишет в PostgreSQL
 * (COPY в trend_archive.sample), храня водяной знак в trend_archive.sync_state.
 *
 * Память ограничена: в окно читается не больше windowHours данных, строки сразу уходят в COPY.
 * Водяной знак и строки коммитятся вместе после каждого окна — прерывание не теряет прогресс.
 */
public final class ArchiveJob implements Runnable {

    /** Окно по умолчанию (для нового тренда) — сутки. */
    static final int WINDOW_HOURS = 24;
    /** Целевое число сэмплов в одном окне: ограничивает память на плотных трендах. */
    static final int TARGET_WINDOW_ROWS = 25000;
    /** Жёсткий предел строк в одном окне: при превышении окно перечитывается меньшим. */
    static final int MAX_WINDOW_ROWS = 50000;
    /** Минимальная длительность окна. */
    static final long MIN_WINDOW_MS = 3600_000L;
    /** Максимальная длительность окна: не даём редким трендам читать весь диапазон одним вызовом. */
    static final long MAX_WINDOW_MS = 31L * 24L * 3600_000L;
    private static final long DEFAULT_WINDOW_MS = WINDOW_HOURS * 3600_000L;

    private static final String COPY_SQL =
            "COPY trend_archive.sample (trend_id, ts, value, state, color, quality) FROM STDIN";
    private static final DateTimeFormatter TS_FMT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSXXX").withZone(ZoneOffset.UTC);

    private static volatile ArchiveJob current;

    private static final class StopSignal extends RuntimeException {
        private static final long serialVersionUID = 1L;
        static final StopSignal INSTANCE = new StopSignal();

        private StopSignal() {
            super("stop", null, false, false);
        }
    }

    private static final class WindowTooBig extends RuntimeException {
        private static final long serialVersionUID = 1L;
        static final WindowTooBig INSTANCE = new WindowTooBig();

        private WindowTooBig() {
            super("window too big", null, false, false);
        }
    }

    private final File dataDir;
    private final double heapPct;

    public volatile String status = "running";
    public volatile String message = "";
    public volatile String currentTrend = "";
    public volatile long startedAt = System.currentTimeMillis();
    public volatile long finishedAt;
    public volatile long totalRows;
    public volatile long totalWindows;
    public volatile long plannedWindows;
    public volatile boolean cancel;
    public final List<String> lines = Collections.synchronizedList(new ArrayList<String>());

    private CopyManager copyManager;
    /** Общее хранение из pg.properties; 0 — всё. */
    private int retentionDays;
    /** Сбор остановлен из-за нехватки heap; повторный запуск продолжит с водяного знака. */
    private boolean paused;

    // состояние текущего окна
    private long wTrendId;
    private StringBuilder wSb;
    private long wRows;
    private long wLastTs;

    public ArchiveJob(File dataDir, double heapPct) {
        this.dataDir = dataDir;
        this.heapPct = Math.min(0.9, Math.max(0.3, heapPct));
    }

    // ======================= управление =======================

    public boolean isRunning() {
        return "running".equals(status);
    }

    public static ArchiveJob current() {
        return current;
    }

    /** null — если уже идёт сбор. */
    public static synchronized ArchiveJob start(ArchiveJob job) {
        if (current != null && current.isRunning()) {
            return null;
        }
        current = job;
        Thread t = new Thread(job, "TrendExport-archive");
        t.setDaemon(true);
        t.setPriority(Thread.MIN_PRIORITY);
        t.start();
        return job;
    }

    public void requestStop() {
        cancel = true;
    }

    // ======================= основной цикл =======================

    @Override
    public void run() {
        try {
            PgConfig.Config cfg = PgConfig.load(dataDir);
            retentionDays = cfg.retentionDays;
            Class.forName("org.postgresql.Driver");
            try (Connection pg = DriverManager.getConnection(cfg.url, cfg.user, cfg.password)) {
                pg.setAutoCommit(false);
                ArchiveSchema.ensure(pg);
                pg.commit();
                copyManager = pg.unwrap(PGConnection.class).getCopyAPI();

                List<SelectedStore.Entry> list = SelectedStore.list(dataDir);
                int done = 0;
                if (list.isEmpty()) {
                    note("список выбранных трендов пуст");
                }
                SystemConnection conn = DirectAccess.getDirectAccess().getRootSystemConnection();
                for (SelectedStore.Entry e : list) {
                    if (cancel) {
                        break;
                    }
                    if (!e.enabled) {
                        note("пропуск (выключен): " + e.name);
                        continue;
                    }
                    currentTrend = e.name;
                    try {
                        collectTrend(pg, conn, e);
                        pg.commit();
                        if (!paused) {
                            done++;
                        }
                    } catch (Throwable t) {
                        try {
                            pg.rollback();
                        } catch (SQLException ignored) {
                        }
                        note("ОШИБКА " + e.name + ": " + cut(String.valueOf(rootCause(t)), 300));
                    }
                    if (paused) {
                        break;
                    }
                }
                currentTrend = "";
                status = cancel ? "cancelled" : (paused ? "paused" : "done");
                if (paused) {
                    message = "пауза: heap выше порога; запустите сбор снова — продолжит с водяного знака";
                    note("пауза: прогресс сохранён, итого трендов " + done + ", строк " + totalRows
                            + ", окон " + totalWindows);
                } else {
                    note("итого: трендов " + done + ", строк " + totalRows + ", окон " + totalWindows);
                }
            }
        } catch (Throwable t) {
            status = "error";
            message = cut(String.valueOf(rootCause(t)), 500);
            note("ошибка: " + message);
        } finally {
            finishedAt = System.currentTimeMillis();
            currentTrend = "";
        }
    }

    private void collectTrend(Connection pg, SystemConnection conn, SelectedStore.Entry e) throws Exception {
        long trendId = upsertMeta(pg, e);
        note("старт: " + e.name);

        final long[] times = {0, 0};
        final long[] info = {0, 0}; // [0] — интервал сэмплирования (0, если тренд не интервальный), [1] — всего сэмплов
        conn.runReadAction(FieldAccessFactory.newDisabledFieldAccess(), new ReadAction() {
            @Override
            public void execute(SystemAccess access) throws Exception {
                Tree geo = access.getTree(SystemTree.Geographic);
                Location loc = TrendFinder.resolve(geo, e.id);
                TrendSource ts = loc.getAspect(TrendSource.class);
                if (ts == null) {
                    throw new IllegalStateException("нет TrendSource: " + e.path);
                }
                Date o = ts.getOldestSampleTimeInDatabase();
                Date l = ts.getLatestSampleTimeInDatabase();
                if (o != null) {
                    times[0] = o.getTime();
                }
                if (l != null) {
                    times[1] = l.getTime();
                }
                try {
                    if (ts.isInterval()) {
                        info[0] = Math.max(0L, ts.getSampleInterval());
                    }
                } catch (Throwable ignored) {
                }
                try {
                    info[1] = Math.max(0L, ts.getNumberOfSamplesInDatabase());
                } catch (Throwable ignored) {
                }
            }
        });
        if (times[0] <= 0 || times[1] <= 0) {
            note("  нет истории в системной БД, пропуск");
            return;
        }
        long latest = times[1];

        Timestamp last = getLastTs(pg, trendId);
        long from = last != null ? last.getTime() + 1 : times[0];
        if (from > latest) {
            note("  новых данных нет");
            return;
        }

        long window = chooseWindow(times[0], times[1], info[0], info[1]);
        long plannedRemaining = estimateWindows(from, latest, window);
        int estWindows = (int) Math.min(Integer.MAX_VALUE, plannedRemaining);
        plannedWindows += plannedRemaining;
        updateWindow(pg, trendId, windowHours(window));
        note("  окно " + windowLabel(window) + ", оценка окон: " + estWindows);

        long cursor = from;
        long rows = 0;
        int windows = 0;
        int step = Math.max(1, estWindows / 10);
        while (cursor <= latest) {
            if (cancel) {
                break;
            }
            if (heapTooHigh()) {
                note("  heap выше порога — ждём освобождения…");
                if (!waitForHeap()) {
                    if (!cancel) {
                        paused = true;
                        note("  пауза: heap не освободился");
                    }
                    break;
                }
                note("  продолжаю");
            }
            long end = Math.min(cursor + window - 1, latest);
            long[] cnt = new long[1];
            long lastTs = readWindow(conn, pg, trendId, e.id, cursor, end, cnt);
            if (lastTs == -1L) {
                long oldWindow = window;
                window = Math.max(MIN_WINDOW_MS, window / 2);
                if (window >= oldWindow) {
                    throw new IllegalStateException("окно переполнено даже при минимальном размере 1 ч");
                }
                note("  окно " + windowLabel(oldWindow) + " переполнено, уменьшаю до " + windowLabel(window));
                long rem = estimateWindows(cursor, latest, window);
                plannedWindows += rem - plannedRemaining;
                plannedRemaining = rem;
                estWindows = windows + (int) Math.min(Integer.MAX_VALUE, rem);
                step = Math.max(1, estWindows / 10);
                updateWindow(pg, trendId, windowHours(window));
                continue;
            }
            rows += cnt[0];
            windows++;
            totalRows += cnt[0];
            totalWindows++;
            if (lastTs > 0) {
                saveWatermark(pg, trendId, lastTs);
            }
            pg.commit();
            cursor = end + 1;
            if (cnt[0] > 0) {
                long adapted = adaptWindow(window, cnt[0]);
                if (adapted != window) {
                    window = adapted;
                    updateWindow(pg, trendId, windowHours(window));
                }
            }
            long rem = estimateWindows(cursor, latest, window);
            plannedWindows += rem - plannedRemaining;
            plannedRemaining = rem;
            estWindows = windows + (int) Math.min(Integer.MAX_VALUE, rem);
            step = Math.max(1, estWindows / 10);
            if (windows % step == 0 && windows < estWindows) {
                note("  окно " + windows + "/" + estWindows + ", строк " + rows);
            }
        }
        if (retentionDays > 0) {
            deleteOld(pg, trendId, retentionDays);
        }
        note(paused ? "  пауза: строк " + rows + ", окон " + windows
                : "  готово: строк " + rows + ", окон " + windows);
    }

    private static long estimateWindows(long fromMs, long latestMs, long windowMs) {
        if (fromMs > latestMs || windowMs <= 0) {
            return 0L;
        }
        return (latestMs - fromMs) / windowMs + 1;
    }

    private static int windowHours(long ms) {
        return (int) Math.max(1L, (ms + 3599_999L) / 3600_000L);
    }

    /** По фактическому числу строк подгоняет длительность следующего окна к TARGET_WINDOW_ROWS. */
    private static long adaptWindow(long currentWindow, long rows) {
        long next = currentWindow;
        if (rows > TARGET_WINDOW_ROWS * 5L / 4L) {
            next = (long) ((double) currentWindow * TARGET_WINDOW_ROWS / rows);
        } else if (rows < TARGET_WINDOW_ROWS / 2L) {
            next = currentWindow * 2L;
        }
        return Math.max(MIN_WINDOW_MS, Math.min(next, MAX_WINDOW_MS));
    }

    /**
     * Длительность окна по частоте тренда: примерно TARGET_WINDOW_ROWS сэмплов на окно.
     * Для интервальных трендов используем точный sampleInterval, для остальных — среднюю
     * плотность по всей истории. Ограничена от MIN_WINDOW_MS до MAX_WINDOW_MS.
     */
    private static long chooseWindow(long oldest, long latest, long sampleIntervalMs, long totalSamples) {
        long window;
        if (sampleIntervalMs > 0) {
            if (sampleIntervalMs > Long.MAX_VALUE / TARGET_WINDOW_ROWS) {
                window = MAX_WINDOW_MS;
            } else {
                window = sampleIntervalMs * TARGET_WINDOW_ROWS;
            }
        } else {
            long span = latest - oldest;
            if (span > 0 && totalSamples > 1) {
                double samplesPerMs = (double) totalSamples / (double) span;
                window = (long) (TARGET_WINDOW_ROWS / samplesPerMs);
            } else {
                window = DEFAULT_WINDOW_MS;
            }
        }
        return Math.max(MIN_WINDOW_MS, Math.min(window, MAX_WINDOW_MS));
    }

    private static String windowLabel(long ms) {
        long hours = Math.max(1L, (ms + 3599_999L) / 3600_000L);
        if (hours >= 48) {
            return (hours / 24) + " сут";
        }
        return hours + " ч";
    }

    /**
     * Читает окно из WebCTRL в память (текст для COPY), затем одним COPY отправляет в PostgreSQL.
     * Возвращает ts последнего записанного сэмпла, 0 если данных не было,
     * -1 если строк в окне больше MAX_WINDOW_ROWS (окно нужно перечитать меньшим).
     */
    private long readWindow(SystemConnection conn, Connection pg, long trendId, String lookup,
                            long startMs, long endMs, long[] outSamples) throws Exception {
        wTrendId = trendId;
        wSb = new StringBuilder(1 << 16);
        wRows = 0;
        wLastTs = 0;

        final long from = startMs;
        final long to = endMs;
        try {
            conn.runReadAction(FieldAccessFactory.newDisabledFieldAccess(), new ReadAction() {
                @Override
                public void execute(SystemAccess access) throws Exception {
                    Tree geo = access.getTree(SystemTree.Geographic);
                    Location loc = TrendFinder.resolve(geo, lookup);
                    TrendSource ts = loc.getAspect(TrendSource.class);
                    if (ts == null) {
                        throw new IllegalStateException("нет TrendSource: " + lookup);
                    }
                    TrendRange range = TrendRangeFactory.byDateRange(new Date(from), new Date(to));
                    switch (ts.getType()) {
                        case Analog: {
                            TrendData<TrendAnalogSample> data =
                                    ((AnalogTrendSource) ts).getTrendData(range);
                            data.process(new AnalogProc());
                            break;
                        }
                        case Digital: {
                            TrendData<TrendDigitalSample> data =
                                    ((DigitalTrendSource) ts).getTrendData(range);
                            data.process(new DigitalProc());
                            break;
                        }
                        case EquipmentColor: {
                            TrendData<TrendEquipmentColorSample> data =
                                    ((EquipmentColorTrendSource) ts).getTrendData(range);
                            data.process(new ColorProc());
                            break;
                        }
                        default:
                            throw new IllegalStateException("тип тренда не поддержан: " + ts.getType());
                    }
                }
            });
        } catch (Throwable t) {
            Throwable cause = rootCause(t);
            if (cause instanceof StopSignal) {
                outSamples[0] = 0;
                return 0;
            }
            if (cause instanceof WindowTooBig) {
                outSamples[0] = 0;
                return -1L;
            }
            throw t instanceof Exception ? (Exception) t : new RuntimeException(t);
        }

        outSamples[0] = wRows;
        if (wRows == 0) {
            return 0;
        }
        ArchiveSchema.ensurePartitions(pg, startMs, endMs);
        byte[] bytes = wSb.toString().getBytes(StandardCharsets.UTF_8);
        CopyIn copy = copyManager.copyIn(COPY_SQL);
        try {
            copy.writeToCopy(bytes, 0, bytes.length);
            copy.endCopy();
        } catch (Exception e) {
            try {
                copy.cancelCopy();
            } catch (Exception ignored) {
            }
            throw e;
        }
        return wLastTs;
    }

    private void appendRow(long ts, String value, String state, String color, int quality) {
        if (cancel) {
            throw StopSignal.INSTANCE;
        }
        if (wRows >= MAX_WINDOW_ROWS) {
            throw WindowTooBig.INSTANCE;
        }
        wSb.append(wTrendId).append('\t')
                .append(TS_FMT.format(Instant.ofEpochMilli(ts))).append('\t')
                .append(value).append('\t')
                .append(state).append('\t')
                .append(color).append('\t')
                .append(quality).append('\n');
        wRows++;
        wLastTs = ts;
    }

    // ======================= процессоры WebCTRL =======================

    private final class AnalogProc implements TrendProcessor<TrendAnalogSample> {
        @Override
        public void processStart(Date d, TrendAnalogSample s) {
        }

        @Override
        public void processData(TrendAnalogSample s) {
            double v = s.doubleValue();
            appendRow(s.getTimeInMillis(), Double.isNaN(v) ? "\\N" : Double.toString(v), "\\N", "\\N", 0);
        }

        @Override
        public void processEnd(Date d, TrendAnalogSample s) {
        }

        @Override
        public void processHole(Date from, Date to) {
        }
    }

    private final class DigitalProc implements TrendProcessor<TrendDigitalSample> {
        @Override
        public void processStart(Date d, TrendDigitalSample s) {
        }

        @Override
        public void processData(TrendDigitalSample s) {
            appendRow(s.getTimeInMillis(), "\\N", s.getState() ? "t" : "f", "\\N", 0);
        }

        @Override
        public void processEnd(Date d, TrendDigitalSample s) {
        }

        @Override
        public void processHole(Date from, Date to) {
        }
    }

    private final class ColorProc implements TrendProcessor<TrendEquipmentColorSample> {
        @Override
        public void processStart(Date d, TrendEquipmentColorSample s) {
        }

        @Override
        public void processData(TrendEquipmentColorSample s) {
            String color = "\\N";
            try {
                if (s.value() != null && s.value().getColor() != null) {
                    color = Integer.toString(s.value().getColor().getRGB());
                }
            } catch (Exception ignored) {
            }
            appendRow(s.getTimeInMillis(), "\\N", "\\N", color, 0);
        }

        @Override
        public void processEnd(Date d, TrendEquipmentColorSample s) {
        }

        @Override
        public void processHole(Date from, Date to) {
        }
    }

    // ======================= PostgreSQL =======================

    private long upsertMeta(Connection pg, SelectedStore.Entry e) throws SQLException {
        String sql = "INSERT INTO trend_archive.trend_meta "
                + "(persistent_id, name, path, kind, window_hours, retention_days, enabled) "
                + "VALUES (?,?,?,?,?,?,?) "
                + "ON CONFLICT (persistent_id) DO UPDATE SET name=EXCLUDED.name, path=EXCLUDED.path, "
                + "kind=EXCLUDED.kind, window_hours=EXCLUDED.window_hours, "
                + "retention_days=EXCLUDED.retention_days, enabled=EXCLUDED.enabled "
                + "RETURNING trend_id";
        try (PreparedStatement ps = pg.prepareStatement(sql)) {
            ps.setString(1, e.id);
            ps.setString(2, e.name);
            ps.setString(3, e.path);
            ps.setString(4, e.kind);
            ps.setInt(5, WINDOW_HOURS);
            ps.setInt(6, retentionDays);
            ps.setBoolean(7, e.enabled);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    private void updateWindow(Connection pg, long trendId, int windowHours) throws SQLException {
        try (PreparedStatement ps = pg.prepareStatement(
                "UPDATE trend_archive.trend_meta SET window_hours = ? WHERE trend_id = ?")) {
            ps.setInt(1, windowHours);
            ps.setLong(2, trendId);
            ps.executeUpdate();
        }
    }

    private Timestamp getLastTs(Connection pg, long trendId) throws SQLException {
        try (PreparedStatement ps = pg.prepareStatement(
                "SELECT last_ts FROM trend_archive.sync_state WHERE trend_id = ?")) {
            ps.setLong(1, trendId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getTimestamp(1);
                }
                return null;
            }
        }
    }

    private void saveWatermark(Connection pg, long trendId, long lastTs) throws SQLException {
        String sql = "INSERT INTO trend_archive.sync_state (trend_id, last_ts, updated_at) "
                + "VALUES (?, ?, now()) "
                + "ON CONFLICT (trend_id) DO UPDATE SET last_ts = EXCLUDED.last_ts, updated_at = now()";
        try (PreparedStatement ps = pg.prepareStatement(sql)) {
            ps.setLong(1, trendId);
            ps.setTimestamp(2, new Timestamp(lastTs));
            ps.executeUpdate();
        }
    }

    private void deleteOld(Connection pg, long trendId, int retentionDays) throws SQLException {
        long cutoff = System.currentTimeMillis() - retentionDays * 86_400_000L;
        try (PreparedStatement ps = pg.prepareStatement(
                "DELETE FROM trend_archive.sample WHERE trend_id = ? AND ts < ?")) {
            ps.setLong(1, trendId);
            ps.setTimestamp(2, new Timestamp(cutoff));
            int n = ps.executeUpdate();
            note("  retention " + retentionDays + " дн: удалено строк " + n);
        }
    }

    // ======================= служебное =======================

    private void note(String s) {
        lines.add(s);
        if (lines.size() > 600) {
            lines.remove(0);
        }
        System.out.println("[TrendExport archive] " + s);
    }

    private boolean heapTooHigh() {
        long max = Runtime.getRuntime().maxMemory();
        Runtime rt = Runtime.getRuntime();
        long used = rt.totalMemory() - rt.freeMemory();
        return max > 0 && used > (long) (heapPct * max);
    }

    /**
     * Heap выше порога — обычно это просто ещё не собранный мусор. Пробуем освободить его
     * и подождать; если не помогло — возвращаем false, и сбор останавливается в статусе paused.
     */
    private boolean waitForHeap() {
        System.gc();
        for (int i = 0; i < 5; i++) {
            if (cancel) {
                return false;
            }
            try {
                Thread.sleep(2000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            if (!heapTooHigh()) {
                return true;
            }
        }
        return false;
    }

    private static Throwable rootCause(Throwable t) {
        Throwable cur = t;
        int guard = 0;
        while (cur.getCause() != null && cur.getCause() != cur && guard++ < 12) {
            cur = cur.getCause();
        }
        return cur;
    }

    private static String cut(String s, int max) {
        if (s == null) {
            return "";
        }
        return s.length() <= max ? s : s.substring(0, max) + "…";
    }

    // ======================= JSON для UI =======================

    public String toJson() {
        StringBuilder sb = new StringBuilder(1024);
        sb.append('{');
        sb.append("\"status\":").append(Json.q(status)).append(',');
        sb.append("\"message\":").append(Json.q(message)).append(',');
        sb.append("\"currentTrend\":").append(Json.q(currentTrend)).append(',');
        sb.append("\"startedAt\":").append(startedAt).append(',');
        sb.append("\"finishedAt\":").append(finishedAt).append(',');
        sb.append("\"totalRows\":").append(totalRows).append(',');
        sb.append("\"totalWindows\":").append(totalWindows).append(',');
        sb.append("\"plannedWindows\":").append(plannedWindows).append(',');
        sb.append("\"heapUsedMb\":").append((Runtime.getRuntime().totalMemory()
                - Runtime.getRuntime().freeMemory()) / (1024 * 1024)).append(',');
        sb.append("\"heapMaxMb\":").append(Runtime.getRuntime().maxMemory() / (1024 * 1024)).append(',');
        sb.append("\"lines\":[");
        List<String> snapshot;
        synchronized (lines) {
            snapshot = new ArrayList<String>(lines);
        }
        int from = Math.max(0, snapshot.size() - 200);
        for (int i = from; i < snapshot.size(); i++) {
            if (i > from) {
                sb.append(',');
            }
            sb.append(Json.q(snapshot.get(i)));
        }
        sb.append("]}");
        return sb.toString();
    }
}
