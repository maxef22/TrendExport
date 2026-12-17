package com.controlj.addon.trendprobe;

import com.controlj.green.addonsupport.access.ActionExecutionException;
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
import com.controlj.green.addonsupport.access.trend.TrendSample;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.List;

/**
 * Замер чтения тренда: одно окно = один вызов getTrendData() + один проход по сэмплам.
 *
 * Режимы:
 *   scan   — окна подряд от from до to (проверка, что чтение масштабируется по длине окна);
 *   offset — одно и то же окно на разной глубине (проверка, зависит ли стоимость от глубины);
 *   paged  — limitFromStart(pageLimit) с продвижением по последнему ts (страховка для больших трендов).
 *
 * Всё, что попадает в память, ограничено: сэмплы сразу уходят в файл, буфер фиксированный.
 * Поток один, приоритет минимальный, есть отмена и защита по heap.
 */
public final class ProbeJob implements Runnable {

    private static volatile ProbeJob current;

    /** Окно замера. */
    public static final class Win {
        public int idx;
        public String label = "";
        public long fromMs;
        public long toMs;
        public long callMs;
        public long streamMs;
        public long samples;
        public long holes;
        public long errors;
        public long bookends;
        public long heapBeforeMb;
        public long heapAfterMb;
        public long heapPeakMb;
        public String status = "ok";
        public String note = "";

        String toJson() {
            StringBuilder sb = new StringBuilder(192);
            sb.append('{');
            sb.append("\"idx\":").append(idx).append(',');
            sb.append("\"label\":").append(Json.q(label)).append(',');
            sb.append("\"from\":").append(Json.q(Instant.ofEpochMilli(fromMs).toString())).append(',');
            sb.append("\"to\":").append(Json.q(Instant.ofEpochMilli(toMs).toString())).append(',');
            sb.append("\"callMs\":").append(callMs).append(',');
            sb.append("\"streamMs\":").append(streamMs).append(',');
            sb.append("\"samples\":").append(samples).append(',');
            sb.append("\"holes\":").append(holes).append(',');
            sb.append("\"errors\":").append(errors).append(',');
            sb.append("\"heapBeforeMb\":").append(heapBeforeMb).append(',');
            sb.append("\"heapAfterMb\":").append(heapAfterMb).append(',');
            sb.append("\"heapPeakMb\":").append(heapPeakMb).append(',');
            sb.append("\"status\":").append(Json.q(status)).append(',');
            sb.append("\"note\":").append(Json.q(note));
            sb.append('}');
            return sb.toString();
        }
    }

    /** Сигнал «остановить чтение» — единственный способ выйти из process() досрочно. */
    private static final class StopSignal extends RuntimeException {
        private static final long serialVersionUID = 1L;
        static final StopSignal INSTANCE = new StopSignal();

        private StopSignal() {
            super("stop", null, false, false);
        }
    }

    // ---- параметры запуска (не меняются) ----
    private final String runId;
    private final String mode;
    private final String trendQuery;
    private final long fromMs;
    private final long toMs;
    private final int windowHours;
    private final int maxSamples;
    private final int pageLimit;
    private final double heapPct;
    private final boolean fieldAccess;
    private final boolean useProcess;
    private final String depthsCsv;
    private final File outDir;
    private final boolean paged;

    // ---- состояние запуска (читает сервлет) ----
    public volatile String status = "running";
    public volatile String message = "";
    public volatile String trendInfo = "";
    public volatile String trendPath = "";
    /** Persistent id в нотации WebCTRL, которую вернул resolve (например DBID:1:19089). */
    public volatile String trendId = "";
    public volatile long startedAt = System.currentTimeMillis();
    public volatile long finishedAt;
    public volatile long totalSamples;
    public volatile long totalHoles;
    public volatile long totalErrors;
    public volatile long totalMs;
    public volatile boolean cancel;
    public volatile String dataFile = "";
    public volatile String metricsFile = "";
    public final List<Win> windows = Collections.synchronizedList(new ArrayList<Win>());

    // ---- изменяемое состояние одного окна ----
    private BufferedWriter dataW;
    private BufferedWriter metricsW;
    private int wIdx;
    private long wSamples;
    private long wHoles;
    private long wErrors;
    private long wBookends;
    private long wFirstTs;
    private long wLastTs;
    private long wPeakHeap;
    private boolean wLimitHit;
    private String wNote = "";
    private long wCallMs;

    /** Резолвнутый persistent id: чтобы не гонять обход дерева на каждом окне. */
    private volatile String trendLookup = "";

    public ProbeJob(String runId, String mode, String trendQuery, long fromMs, long toMs,
                    int windowHours, int maxSamples, int pageLimit, double heapPct,
                    boolean fieldAccess, boolean useProcess, String depthsCsv, File outDir) {
        this.runId = runId;
        this.mode = mode;
        this.trendQuery = trendQuery;
        this.fromMs = fromMs;
        this.toMs = toMs;
        this.windowHours = Math.max(1, windowHours);
        this.maxSamples = Math.max(1000, maxSamples);
        this.pageLimit = Math.max(1000, pageLimit);
        this.heapPct = Math.min(0.9, Math.max(0.3, heapPct));
        this.fieldAccess = fieldAccess;
        this.useProcess = useProcess;
        this.depthsCsv = depthsCsv;
        this.outDir = outDir;
        this.paged = "paged".equals(mode);
    }

    // ======================= запуск / управление =======================

    public boolean isRunning() {
        return "running".equals(status);
    }

    public static ProbeJob current() {
        return current;
    }

    /** Возвращает null, если уже что-то выполняется. */
    public static synchronized ProbeJob start(ProbeJob job) {
        if (current != null && current.isRunning()) {
            return null;
        }
        current = job;
        Thread t = new Thread(job, "TrendExport-worker");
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
            if (!outDir.exists() && !outDir.mkdirs()) {
                throw new IOException("не удалось создать каталог " + outDir);
            }
            dataFile = new File(outDir, runId + "-data.csv").getAbsolutePath();
            metricsFile = new File(outDir, runId + "-windows.csv").getAbsolutePath();
            dataW = new BufferedWriter(new OutputStreamWriter(
                    new FileOutputStream(dataFile), StandardCharsets.UTF_8), 1 << 16);
            metricsW = new BufferedWriter(new OutputStreamWriter(
                    new FileOutputStream(metricsFile), StandardCharsets.UTF_8), 1 << 16);
            dataW.write("# run;" + runId + ";mode;" + mode + ";trend;" + trendQuery + "\n");
            dataW.write("# ts_millis;ts_iso_utc;value;win\n");
            metricsW.write("idx;label;from;to;callMs;streamMs;samples;holes;errors;bookends;"
                    + "heapBeforeMb;heapAfterMb;heapPeakMb;status;note\n");

            SystemConnection conn = DirectAccess.getDirectAccess().getRootSystemConnection();
            readMeta(conn);
            metricsW.write("# run;" + runId + ";mode;" + mode + ";trend;" + trendQuery
                    + ";id;" + trendId + ";info;" + trendInfo.replace(';', ',').replace('\n', ' ') + "\n");
            metricsW.flush();

            if ("offset".equals(mode)) {
                runOffset(conn);
            } else if (paged) {
                runPaged(conn);
            } else {
                runScan(conn);
            }

            status = cancel ? "cancelled" : "done";
            writeSummary();
        } catch (Throwable t) {
            status = "error";
            message = cut(String.valueOf(t), 500);
        } finally {
            finishedAt = System.currentTimeMillis();
            closeQuietly(dataW);
            closeQuietly(metricsW);
        }
    }

    private void runScan(SystemConnection conn) {
        long window = windowHours * 3600_000L;
        long cursor = fromMs;
        int idx = 0;
        while (cursor < toMs) {
            if (cancel) {
                break;
            }
            if (heapTooHigh()) {
                message = "остановлено: heap выше порога";
                break;
            }
            long end = Math.min(cursor + window - 1, toMs);
            readWindow(conn, idx++, "scan", cursor, end);
            cursor = end + 1;
        }
    }

    private void runPaged(SystemConnection conn) {
        long cursor = fromMs;
        int idx = 0;
        int guard = 0;
        while (cursor < toMs && guard++ < 10000) {
            if (cancel) {
                break;
            }
            if (heapTooHigh()) {
                message = "остановлено: heap выше порога";
                break;
            }
            readWindow(conn, idx++, "paged", cursor, toMs);
            if (wLastTs <= 0 || wLastTs >= toMs) {
                break;
            }
            cursor = wLastTs + 1;
        }
    }

    private void runOffset(SystemConnection conn) {
        long window = windowHours * 3600_000L;
        long now = System.currentTimeMillis();
        int idx = 0;
        for (String raw : depthsCsv.split(",")) {
            String d = raw.trim();
            if (d.isEmpty()) {
                continue;
            }
            int days;
            try {
                days = Integer.parseInt(d);
            } catch (NumberFormatException e) {
                continue;
            }
            long end = now - days * 86_400_000L;
            long start = end - window + 1;
            if (start <= 0) {
                continue;
            }
            if (cancel || heapTooHigh()) {
                break;
            }
            readWindow(conn, idx++, "offset-" + days + "d", start, end);
        }
    }

    // ======================= метаданные тренда =======================

    private void readMeta(SystemConnection conn) throws Exception {
        conn.runReadAction(new ReadAction() {
            @Override
            public void execute(SystemAccess access) throws Exception {
                Tree geo = access.getTree(SystemTree.Geographic);
                Location loc = TrendFinder.resolve(geo, trendQuery);
                TrendSource ts = loc.getAspect(TrendSource.class);
                if (ts == null) {
                    throw new IllegalStateException("у точки нет аспекта TrendSource: " + loc.getDisplayPath());
                }
                trendPath = loc.getDisplayPath();
                String lookup = loc.getPersistentLookupString(true);
                if (lookup != null && !lookup.isEmpty()) {
                    trendLookup = lookup;
                    trendId = lookup;
                }
                StringBuilder sb = new StringBuilder(256);
                sb.append("path=").append(trendPath);
                sb.append(", type=").append(ts.getType());
                sb.append(", enabled=").append(ts.isEnabled());
                sb.append(", samplesInDb=").append(ts.getNumberOfSamplesInDatabase());
                sb.append(", oldest=").append(ts.getOldestSampleTimeInDatabase());
                sb.append(", latest=").append(ts.getLatestSampleTimeInDatabase());
                try {
                    sb.append(", intervalSec=").append(ts.getSampleInterval());
                } catch (Exception e) {
                    sb.append(", intervalSec=?");
                }
                sb.append(", cov=").append(ts.isCOV());
                trendInfo = sb.toString();
            }
        });
    }

    // ======================= одно окно =======================

    private void readWindow(SystemConnection conn, int idx, String label, long startMs, long endMs) {
        wIdx = idx;
        wSamples = 0;
        wHoles = 0;
        wErrors = 0;
        wBookends = 0;
        wFirstTs = 0;
        wLastTs = 0;
        wLimitHit = false;
        wNote = "";
        wCallMs = 0;

        long heapBefore = usedHeap();
        wPeakHeap = heapBefore;
        long t0 = System.nanoTime();
        String winStatus = "ok";

        final long from = startMs;
        final long to = endMs;
        final String lookup = trendLookup;

        try {
            conn.runReadAction(
                    fieldAccess ? FieldAccessFactory.newFieldAccess() : FieldAccessFactory.newDisabledFieldAccess(),
                    new ReadAction() {
                        @Override
                        public void execute(SystemAccess access) throws Exception {
                            Tree geo = access.getTree(SystemTree.Geographic);
                            String q = (lookup == null || lookup.isEmpty()) ? trendQuery : lookup;
                            Location loc = TrendFinder.resolve(geo, q);
                            TrendSource ts = loc.getAspect(TrendSource.class);
                            if (ts == null) {
                                throw new IllegalStateException("нет TrendSource: " + loc.getDisplayPath());
                            }
                            TrendRange range = TrendRangeFactory.byDateRange(new Date(from), new Date(to));
                            if (paged) {
                                range = range.limitFromStart(pageLimit);
                            }

                            long tCall = System.nanoTime();
                            switch (ts.getType()) {
                                case Analog: {
                                    TrendData<TrendAnalogSample> data =
                                            ((AnalogTrendSource) ts).getTrendData(range);
                                    wCallMs = (System.nanoTime() - tCall) / 1_000_000L;
                                    if (useProcess) {
                                        data.process(new AnalogProc());
                                    } else {
                                        iterate(data.getSamples());
                                    }
                                    break;
                                }
                                case Digital: {
                                    TrendData<TrendDigitalSample> data =
                                            ((DigitalTrendSource) ts).getTrendData(range);
                                    wCallMs = (System.nanoTime() - tCall) / 1_000_000L;
                                    if (useProcess) {
                                        data.process(new DigitalProc());
                                    } else {
                                        iterate(data.getSamples());
                                    }
                                    break;
                                }
                                case EquipmentColor: {
                                    TrendData<TrendEquipmentColorSample> data =
                                            ((EquipmentColorTrendSource) ts).getTrendData(range);
                                    wCallMs = (System.nanoTime() - tCall) / 1_000_000L;
                                    if (useProcess) {
                                        data.process(new ColorProc());
                                    } else {
                                        iterate(data.getSamples());
                                    }
                                    break;
                                }
                                default:
                                    throw new IllegalStateException("тип тренда не поддержан: " + ts.getType());
                            }
                        }
                    });
        } catch (Throwable t) {
            Throwable cause = unwrap(t);
            if (cause instanceof StopSignal) {
                if (wLimitHit) {
                    winStatus = "limit";
                    wNote = "остановлено по maxSamples=" + maxSamples;
                } else if (cancel) {
                    winStatus = "cancel";
                }
            } else {
                winStatus = "error";
                wErrors++;
                wNote = cut(String.valueOf(cause), 300);
            }
        }

        long elapsed = (System.nanoTime() - t0) / 1_000_000L;
        long heapAfter = usedHeap();
        Win w = new Win();
        w.idx = idx;
        w.label = label;
        w.fromMs = startMs;
        w.toMs = endMs;
        w.callMs = wCallMs;
        w.streamMs = Math.max(0, elapsed - wCallMs);
        w.samples = wSamples;
        w.holes = wHoles;
        w.errors = wErrors;
        w.bookends = wBookends;
        w.heapBeforeMb = heapBefore / (1024 * 1024);
        w.heapAfterMb = heapAfter / (1024 * 1024);
        w.heapPeakMb = Math.max(wPeakHeap, Math.max(heapBefore, heapAfter)) / (1024 * 1024);
        w.status = winStatus;
        w.note = wNote;

        windows.add(w);
        if (windows.size() > 500) {
            windows.remove(0);
        }
        totalSamples += wSamples;
        totalHoles += wHoles;
        totalErrors += wErrors;
        totalMs += elapsed;

        writeMetrics(w);
        flushQuietly(dataW);
    }

    /** Итераторный путь (getSamples) — для сравнения с process(). */
    private void iterate(Iterator<? extends TrendSample> it) {
        while (it.hasNext()) {
            TrendSample s = it.next();
            if (s instanceof TrendAnalogSample) {
                onSample(s, analogValue((TrendAnalogSample) s));
            } else if (s instanceof TrendDigitalSample) {
                onSample(s, ((TrendDigitalSample) s).getState() ? "1" : "0");
            } else if (s instanceof TrendEquipmentColorSample) {
                onSample(s, colorValue((TrendEquipmentColorSample) s));
            } else {
                onSample(s, "?");
            }
        }
    }

    private final class AnalogProc implements TrendProcessor<TrendAnalogSample> {
        @Override
        public void processStart(Date date, TrendAnalogSample sample) {
            wBookends++;
        }

        @Override
        public void processData(TrendAnalogSample sample) {
            onSample(sample, analogValue(sample));
        }

        @Override
        public void processEnd(Date date, TrendAnalogSample sample) {
            wBookends++;
        }

        @Override
        public void processHole(Date from, Date to) {
            onHole(from, to);
        }
    }

    private final class DigitalProc implements TrendProcessor<TrendDigitalSample> {
        @Override
        public void processStart(Date date, TrendDigitalSample sample) {
            wBookends++;
        }

        @Override
        public void processData(TrendDigitalSample sample) {
            onSample(sample, sample.getState() ? "1" : "0");
        }

        @Override
        public void processEnd(Date date, TrendDigitalSample sample) {
            wBookends++;
        }

        @Override
        public void processHole(Date from, Date to) {
            onHole(from, to);
        }
    }

    private final class ColorProc implements TrendProcessor<TrendEquipmentColorSample> {
        @Override
        public void processStart(Date date, TrendEquipmentColorSample sample) {
            wBookends++;
        }

        @Override
        public void processData(TrendEquipmentColorSample sample) {
            onSample(sample, colorValue(sample));
        }

        @Override
        public void processEnd(Date date, TrendEquipmentColorSample sample) {
            wBookends++;
        }

        @Override
        public void processHole(Date from, Date to) {
            onHole(from, to);
        }
    }

    private void onSample(TrendSample sample, String value) {
        long ts = sample.getTimeInMillis();
        if (++wSamples > maxSamples) {
            wLimitHit = true;
            throw StopSignal.INSTANCE;
        }
        if (cancel) {
            throw StopSignal.INSTANCE;
        }
        if ((wSamples & 1023) == 0) {
            long used = usedHeap();
            if (used > wPeakHeap) {
                wPeakHeap = used;
            }
        }
        if (wFirstTs == 0) {
            wFirstTs = ts;
        }
        wLastTs = ts;
        try {
            writeSample(ts, value);
        } catch (IOException e) {
            wErrors++;
            if (wNote.isEmpty()) {
                wNote = "ошибка записи: " + e.getMessage();
            }
        }
    }

    private void onHole(Date from, Date to) {
        wHoles++;
        try {
            writeSample(from.getTime(), "HOLE");
        } catch (IOException e) {
            wErrors++;
        }
    }

    private void writeSample(long ts, String value) throws IOException {
        dataW.write(Long.toString(ts));
        dataW.write(';');
        dataW.write(Instant.ofEpochMilli(ts).toString());
        dataW.write(';');
        dataW.write(value);
        dataW.write(';');
        dataW.write(Integer.toString(wIdx));
        dataW.write('\n');
        if ((wSamples & 2047) == 0) {
            dataW.flush();
        }
    }

    private static String analogValue(TrendAnalogSample s) {
        try {
            double v = s.doubleValue();
            return Double.isNaN(v) ? "NaN" : String.valueOf(v);
        } catch (Exception e) {
            return "ERR";
        }
    }

    private static String colorValue(TrendEquipmentColorSample s) {
        try {
            if (s.value() == null || s.value().getColor() == null) {
                return "?";
            }
            return Integer.toString(s.value().getColor().getRGB());
        } catch (Exception e) {
            return "ERR";
        }
    }

    // ======================= служебное =======================

    private void writeMetrics(Win w) {
        try {
            metricsW.write(Integer.toString(w.idx));
            metricsW.write(';');
            metricsW.write(w.label);
            metricsW.write(';');
            metricsW.write(Instant.ofEpochMilli(w.fromMs).toString());
            metricsW.write(';');
            metricsW.write(Instant.ofEpochMilli(w.toMs).toString());
            metricsW.write(';');
            metricsW.write(Long.toString(w.callMs));
            metricsW.write(';');
            metricsW.write(Long.toString(w.streamMs));
            metricsW.write(';');
            metricsW.write(Long.toString(w.samples));
            metricsW.write(';');
            metricsW.write(Long.toString(w.holes));
            metricsW.write(';');
            metricsW.write(Long.toString(w.errors));
            metricsW.write(';');
            metricsW.write(Long.toString(w.bookends));
            metricsW.write(';');
            metricsW.write(Long.toString(w.heapBeforeMb));
            metricsW.write(';');
            metricsW.write(Long.toString(w.heapAfterMb));
            metricsW.write(';');
            metricsW.write(Long.toString(w.heapPeakMb));
            metricsW.write(';');
            metricsW.write(w.status);
            metricsW.write(';');
            metricsW.write(w.note.replace('\n', ' ').replace('\r', ' ').replace(';', ','));
            metricsW.write('\n');
            metricsW.flush();
        } catch (IOException e) {
            wErrors++;
        }
    }

    private void writeSummary() {
        try {
            dataW.write("# SUMMARY;status;" + status + ";samples;" + totalSamples
                    + ";holes;" + totalHoles + ";errors;" + totalErrors
                    + ";windows;" + windows.size() + ";ms;" + totalMs
                    + ";heapUsedMb;" + (usedHeap() / (1024 * 1024))
                    + ";heapMaxMb;" + (Runtime.getRuntime().maxMemory() / (1024 * 1024)) + "\n");
            dataW.flush();
        } catch (IOException ignored) {
            // файл уже мог быть закрыт после ошибки
        }
    }

    private boolean heapTooHigh() {
        long max = Runtime.getRuntime().maxMemory();
        return max > 0 && usedHeap() > (long) (heapPct * max);
    }

    private static long usedHeap() {
        Runtime rt = Runtime.getRuntime();
        return rt.totalMemory() - rt.freeMemory();
    }

    private static Throwable unwrap(Throwable t) {
        Throwable cur = t;
        int guard = 0;
        while (cur.getCause() != null && cur.getCause() != cur && guard++ < 10) {
            if (cur instanceof ActionExecutionException && cur.getCause() != null) {
                cur = cur.getCause();
                continue;
            }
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

    private static void closeQuietly(BufferedWriter w) {
        if (w != null) {
            try {
                w.close();
            } catch (IOException ignored) {
            }
        }
    }

    private static void flushQuietly(BufferedWriter w) {
        if (w != null) {
            try {
                w.flush();
            } catch (IOException ignored) {
            }
        }
    }

    // ======================= JSON для UI =======================

    public String toJson() {
        StringBuilder sb = new StringBuilder(1024);
        sb.append('{');
        sb.append("\"status\":").append(Json.q(status)).append(',');
        sb.append("\"runId\":").append(Json.q(runId)).append(',');
        sb.append("\"mode\":").append(Json.q(mode)).append(',');
        sb.append("\"trend\":").append(Json.q(trendQuery)).append(',');
        sb.append("\"trendPath\":").append(Json.q(trendPath)).append(',');
        sb.append("\"trendId\":").append(Json.q(trendId)).append(',');
        sb.append("\"trendInfo\":").append(Json.q(trendInfo)).append(',');
        sb.append("\"message\":").append(Json.q(message)).append(',');
        sb.append("\"startedAt\":").append(startedAt).append(',');
        sb.append("\"finishedAt\":").append(finishedAt).append(',');
        sb.append("\"totalSamples\":").append(totalSamples).append(',');
        sb.append("\"totalHoles\":").append(totalHoles).append(',');
        sb.append("\"totalErrors\":").append(totalErrors).append(',');
        sb.append("\"totalMs\":").append(totalMs).append(',');
        sb.append("\"dataFile\":").append(Json.q(fileName(dataFile))).append(',');
        sb.append("\"metricsFile\":").append(Json.q(fileName(metricsFile))).append(',');
        sb.append("\"heapUsedMb\":").append(usedHeap() / (1024 * 1024)).append(',');
        sb.append("\"heapMaxMb\":").append(Runtime.getRuntime().maxMemory() / (1024 * 1024)).append(',');
        sb.append("\"windows\":[");
        List<Win> copy;
        synchronized (windows) {
            copy = new ArrayList<Win>(windows);
        }
        for (int i = 0; i < copy.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(copy.get(i).toJson());
        }
        sb.append("]}");
        return sb.toString();
    }

    private static String fileName(String path) {
        if (path == null || path.isEmpty()) {
            return "";
        }
        int i = Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'));
        return i >= 0 ? path.substring(i + 1) : path;
    }
}
