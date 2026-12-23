package com.controlj.addon.trendprobe;

import com.controlj.green.addonsupport.access.DirectAccess;
import com.controlj.green.addonsupport.access.SystemConnection;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.zip.GZIPOutputStream;

/**
 * HTTP-интерфейс стенда:
 *   GET /probe?action=status
 *   GET /probe?action=start&trend=...&mode=scan|offset|paged&...
 *   GET /probe?action=stop
 *   GET /probe?action=list&query=...&depth=3
 *   GET /probe?action=download&file=...
 */
public class ProbeServlet extends HttpServlet {

    private static final long serialVersionUID = 1L;

    static {
        // Драйвер лежит в WEB-INF/lib аддона. Явная загрузка гарантирует регистрацию
        // в DriverManager до первого getConnection (автоподхват в контейнере не всегда
        // успевает: при миграции до запуска ArchiveJob получали «No suitable driver»).
        try {
            Class.forName("org.postgresql.Driver");
        } catch (Throwable e) {
            System.err.println("[TrendExport] не удалось загрузить драйвер PostgreSQL: " + e);
        }
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp)
            throws ServletException, IOException {
        String action = lower(req.getParameter("action"));
        if (action.isEmpty()) {
            action = "status";
        }
        try {
            switch (action) {
                case "start":
                    start(req, resp);
                    break;
                case "stop":
                    stop(resp);
                    break;
                case "list":
                    list(req, resp);
                    break;
                case "tree":
                    tree(req, resp);
                    break;
                case "trends":
                    trends(req, resp);
                    break;
                case "view-trends":
                    viewTrends(resp);
                    break;
                case "view-series":
                    viewSeries(req, resp);
                    break;
                case "catalog":
                    catalog(resp);
                    break;
                case "catalog-scan":
                    catalogScan(resp);
                    break;
                case "catalog-add":
                    catalogAdd(resp);
                    break;
                case "selected-enable-group":
                    selectedEnableGroup(req, resp);
                    break;
                case "selected-enable-all":
                    writeJson(resp, SelectedStore.toJson(SelectedStore.enableAll(outputDir())));
                    break;
                case "selected":
                    selected(resp);
                    break;
                case "select":
                    select(req, resp);
                    break;
                case "unselect":
                    unselect(req, resp);
                    break;
                case "selected-update":
                    selectedUpdate(req, resp);
                    break;
                case "pg-get":
                    pgGet(resp);
                    break;
                case "pg-save":
                    pgSave(req, resp);
                    break;
                case "pg-test":
                    pgTest(resp);
                    break;
                case "pg-init":
                    pgInit(resp);
                    break;
                case "archive-start":
                    archiveStart(resp);
                    break;
                case "archive-stop":
                    archiveStop(resp);
                    break;
                case "archive-status":
                    archiveStatus(resp);
                    break;
                case "archive-migrate":
                    archiveMigrate(resp);
                    break;
                case "archive-reclean":
                    archiveReclean(resp);
                    break;
                case "export-csv":
                    exportCsv(req, resp);
                    break;
                case "download":
                    download(req, resp);
                    break;
                case "status":
                default:
                    status(resp);
                    break;
            }
        } catch (Throwable e) {
            String msg = e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage());
            if (!resp.isCommitted()) {
                try {
                    writeJson(resp, "{\"ok\":false,\"error\":" + Json.q(msg) + "}");
                } catch (IOException ignored) {
                }
            }
        }
    }

    // ======================= действия =======================

    private void start(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String trend = trim(req.getParameter("trend"));
        if (trend.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"не задан тренд\"}");
            return;
        }
        String mode = lower(req.getParameter("mode"));
        if (!"scan".equals(mode) && !"offset".equals(mode) && !"paged".equals(mode)) {
            mode = "scan";
        }

        long from = parseDate(req.getParameter("from"));
        long to = parseDate(req.getParameter("to"));
        if (to <= 0) {
            to = System.currentTimeMillis();
        }
        if (from <= 0 && "scan".equals(mode)) {
            // начало по умолчанию — 7 суток назад; точную самую старую запись подставит пользователь
            from = to - 7 * 86_400_000L;
        }
        if (from >= to) {
            writeJson(resp, "{\"ok\":false,\"error\":\"from >= to\"}");
            return;
        }

        int windowHours = intParam(req, "windowHours", 24);
        int maxSamples = intParam(req, "maxSamples", 200_000);
        int pageLimit = intParam(req, "pageLimit", 50_000);
        double heapPct = doubleParam(req, "heapPct", 0.70);
        boolean fieldAccess = boolParam(req, "fieldAccess", false);
        boolean useProcess = boolParam(req, "useProcess", true);
        String depths = trim(req.getParameter("depths"));
        if (depths.isEmpty()) {
            depths = "0,1,7,30,90,180";
        }

        ArchiveJob arch = ArchiveJob.current();
        if (arch != null && arch.isRunning()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"идёт сбор архива, замер недоступен\"}");
            return;
        }

        String runId = "run-" + LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"));
        ProbeJob job = new ProbeJob(runId, mode, trend, from, to, windowHours, maxSamples, pageLimit,
                heapPct, fieldAccess, useProcess, depths, outputDir());

        ProbeJob started = ProbeJob.start(job);
        if (started == null) {
            writeJson(resp, "{\"ok\":false,\"error\":\"уже выполняется другой замер\"}");
            return;
        }
        writeJson(resp, "{\"ok\":true,\"run\":" + started.toJson() + "}");
    }

    private void stop(HttpServletResponse resp) throws IOException {
        ProbeJob job = ProbeJob.current();
        if (job != null) {
            job.requestStop();
        }
        writeJson(resp, "{\"ok\":true}");
    }

    private void list(HttpServletRequest req, HttpServletResponse resp) throws Exception {
        String query = trim(req.getParameter("query"));
        int depth = intParam(req, "depth", 3);
        int limit = intParam(req, "limit", 100);
        SystemConnection conn = DirectAccess.getDirectAccess().getRootSystemConnection();
        String json = TrendFinder.list(conn, query, depth, limit, trim(req.getParameter("mask")));
        writeJson(resp, json);
    }

    /** Один узел дерева: дети и тренды прямо на нём. node пустой = корень. */
    private void tree(HttpServletRequest req, HttpServletResponse resp) throws Exception {
        String node = trim(req.getParameter("node"));
        SystemConnection conn = DirectAccess.getDirectAccess().getRootSystemConnection();
        writeJson(resp, TrendFinder.node(conn, node));
    }

    /** Тренды под выбранным узлом: сканируется вся ветка (depth по умолчанию — максимум). */
    private void trends(HttpServletRequest req, HttpServletResponse resp) throws Exception {
        String node = trim(req.getParameter("node"));
        int depth = intParam(req, "depth", TrendFinder.MAX_DEPTH);
        int limit = intParam(req, "limit", 500);
        SystemConnection conn = DirectAccess.getDirectAccess().getRootSystemConnection();
        writeJson(resp, TrendFinder.subtree(conn, node, depth, limit, trim(req.getParameter("mask"))));
    }

    /** Список трендов, по которым уже есть почасовой ряд (для страницы просмотра). */
    private void viewTrends(HttpServletResponse resp) throws Exception {
        PgConfig.Config c = PgConfig.load(outputDir());
        try (Connection pg = DriverManager.getConnection(c.url, c.user, c.password)) {
            writeJson(resp, ViewData.listTrends(pg));
        }
    }

    /** Ряд потребления по тренду за период. */
    private void viewSeries(HttpServletRequest req, HttpServletResponse resp) throws Exception {
        String id = trim(req.getParameter("id"));
        long[] range = requestedRange(req);
        String bucket = lower(req.getParameter("bucket"));
        PgConfig.Config c = PgConfig.load(outputDir());
        try (Connection pg = DriverManager.getConnection(c.url, c.user, c.password)) {
            writeJson(resp, ViewData.series(pg, id, range[0], range[1], bucket));
        }
    }

    /** Сохранённый каталог дерева (без повторного сканирования). */
    private void catalog(HttpServletResponse resp) throws IOException {
        writeJson(resp, TreeCatalog.toJson(TreeCatalog.load(outputDir())));
    }

    /** Пройти дерево WebCTRL и сохранить каталог целевых трендов; история не читается. */
    private void catalogScan(HttpServletResponse resp) throws Exception {
        SystemConnection conn = DirectAccess.getDirectAccess().getRootSystemConnection();
        writeJson(resp, TreeCatalog.scan(conn, outputDir()));
    }

    /** Добавить все тренды из сохранённого каталога в список выбранных. */
    private void catalogAdd(HttpServletResponse resp) throws IOException {
        TreeCatalog.Catalog cat = TreeCatalog.load(outputDir());
        if (cat == null || cat.entries == null || cat.entries.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"каталог пуст — сначала «Собрать дерево KPI»\"}");
            return;
        }
        java.util.List<SelectedStore.Entry> list = SelectedStore.addCatalog(outputDir(), cat.entries);
        writeJson(resp, SelectedStore.toJson(list));
    }

    /** Оставить включёнными только тренды выбранной площадки (и группы, если задана). */
    private void selectedEnableGroup(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String site = trim(req.getParameter("site"));
        String group = trim(req.getParameter("group"));
        if (site.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"не задана площадка\"}");
            return;
        }
        TreeCatalog.Catalog cat = TreeCatalog.load(outputDir());
        if (cat == null || cat.entries == null || cat.entries.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"каталог пуст — сначала «Собрать дерево KPI»\"}");
            return;
        }
        java.util.Set<String> catIds = new java.util.HashSet<String>();
        for (TreeCatalog.Entry c : cat.entries) {
            if (c.site == null || !site.equalsIgnoreCase(c.site.trim())) {
                continue;
            }
            if (!group.isEmpty() && (c.groupCode == null || !group.equalsIgnoreCase(c.groupCode.trim()))) {
                continue;
            }
            catIds.add(c.trendId);
        }
        if (catIds.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"в каталоге нет трендов для выбранной площадки/группы\"}");
            return;
        }
        java.util.Set<String> selectedIds = new java.util.HashSet<String>();
        for (SelectedStore.Entry e : SelectedStore.list(outputDir())) {
            if (e.id != null && catIds.contains(e.id)) {
                selectedIds.add(e.id);
            }
        }
        if (selectedIds.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"эти тренды ещё не добавлены в выбранные — нажмите «Добавить все в выбранные»\"}");
            return;
        }
        java.util.List<SelectedStore.Entry> list = SelectedStore.enableOnly(outputDir(), selectedIds);
        writeJson(resp, SelectedStore.toJson(list));
    }

    // ======================= список выбранных трендов =======================

    private void selected(HttpServletResponse resp) throws IOException {
        writeJson(resp, SelectedStore.toJson(SelectedStore.list(outputDir())));
    }

    private void select(HttpServletRequest req, HttpServletResponse resp) throws Exception {
        String trend = trim(req.getParameter("trend"));
        if (trend.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"не задан тренд\"}");
            return;
        }
        try {
            SystemConnection conn = DirectAccess.getDirectAccess().getRootSystemConnection();
            List<SelectedStore.Entry> list = SelectedStore.add(outputDir(), conn, trend);
            writeJson(resp, SelectedStore.toJson(list));
        } catch (Exception e) {
            writeJson(resp, "{\"ok\":false,\"error\":" + Json.q(String.valueOf(e)) + "}");
        }
    }

    private void unselect(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String id = trim(req.getParameter("id"));
        if (id.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"не задан id\"}");
            return;
        }
        List<SelectedStore.Entry> list = SelectedStore.remove(outputDir(), id);
        writeJson(resp, SelectedStore.toJson(list));
    }

    private void download(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String name = trim(req.getParameter("file"));
        if (name.isEmpty() || name.contains("..") || name.contains("/") || name.contains("\\")) {
            resp.sendError(HttpServletResponse.SC_BAD_REQUEST, "bad file");
            return;
        }
        File file = new File(outputDir(), name);
        if (!file.isFile()) {
            resp.sendError(HttpServletResponse.SC_NOT_FOUND, "no such file");
            return;
        }
        resp.setContentType("text/csv; charset=UTF-8");
        resp.setHeader("Content-Disposition", "attachment; filename=\"" + name + "\"");
        resp.setContentLengthLong(file.length());
        OutputStream out = resp.getOutputStream();
        FileInputStream in = new FileInputStream(file);
        try {
            byte[] buf = new byte[1 << 16];
            int n;
            while ((n = in.read(buf)) > 0) {
                out.write(buf, 0, n);
            }
            out.flush();
        } finally {
            in.close();
        }
    }

    private void status(HttpServletResponse resp) throws IOException {
        ProbeJob job = ProbeJob.current();
        if (job == null) {
            writeJson(resp, "{\"ok\":true,\"idle\":true}");
            return;
        }
        writeJson(resp, "{\"ok\":true,\"run\":" + job.toJson() + "}");
    }

    // ======================= экспорт CSV =======================

    private void exportCsv(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String id = trim(req.getParameter("id"));
        if (id.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"не задан id\"}");
            return;
        }
        String source = lower(req.getParameter("source"));
        try {
            if ("webctrl".equals(source) || "wct".equals(source)) {
                exportLive(req, resp, id);
            } else {
                exportFromArchive(req, resp, id);
            }
        } catch (Exception e) {
            if (!resp.isCommitted()) {
                writeJson(resp, "{\"ok\":false,\"error\":" + Json.q(String.valueOf(e)) + "}");
            } else {
                System.err.println("[TrendExport] export: " + e);
            }
        }
    }

    /** CSV всего тренда из архива PostgreSQL (одним потоком, курсором). */
    private void exportFromArchive(HttpServletRequest req, HttpServletResponse resp, String id) throws Exception {
        PgConfig.Config c = PgConfig.load(outputDir());
        long[] range = requestedRange(req);
        long from = range[0];
        long to = range[1];
        try (Connection pg = DriverManager.getConnection(c.url, c.user, c.password)) {
            pg.setAutoCommit(false);
            long trendId = -1;
            String name = "";
            String kind = "";
            try (PreparedStatement ps = pg.prepareStatement(
                    "SELECT trend_id, COALESCE(name, ''), COALESCE(kind, '') "
                            + "FROM trend_archive.trend_meta WHERE persistent_id = ?")) {
                ps.setString(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        trendId = rs.getLong(1);
                        name = rs.getString(2);
                        kind = rs.getString(3);
                    }
                }
            }
            if (trendId < 0) {
                writeJson(resp, "{\"ok\":false,\"error\":\"тренда ещё нет в архиве — сначала «Собрать сейчас»\"}");
                return;
            }

            String timeMode = TrendCsv.normalize(req.getParameter("time"));
            TrendCsv.ValueFilter filter = filterFrom(req);
            resp.setHeader("X-TrendExport-time", timeMode);
            CsvOut out = openCsv(req, resp, name, from, to);
            PrintWriter w = out.writer;
            w.print(TrendCsv.header(timeMode));

            StringBuilder sql = new StringBuilder(
                    "SELECT hour, value FROM trend_archive.sample_hour WHERE trend_id = ? AND value IS NOT NULL");
            List<Object> binds = new ArrayList<Object>();
            binds.add(trendId);
            if (from > 0) {
                sql.append(" AND hour >= ?");
                binds.add(new java.sql.Timestamp(from));
            }
            if (to > 0) {
                sql.append(" AND hour <= ?");
                binds.add(new java.sql.Timestamp(to));
            }
            // По значениям SQL не фильтрует: архив хранит тренд полностью, фильтр применяется
            // только при формировании CSV (ниже, в Java), как и для источника WebCTRL.
            sql.append(" ORDER BY hour");
            try (PreparedStatement ps = pg.prepareStatement(sql.toString(),
                    ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                ps.setFetchSize(5000);
                int i = 1;
                for (Object b : binds) {
                    if (b instanceof Long) {
                        ps.setLong(i++, (Long) b);
                    } else if (b instanceof java.sql.Timestamp) {
                        ps.setTimestamp(i++, (java.sql.Timestamp) b);
                    } else if (b instanceof Double) {
                        ps.setDouble(i++, (Double) b);
                    } else {
                        ps.setObject(i++, b);
                    }
                }
                try (ResultSet rs = ps.executeQuery()) {
                    int n = 0;
                    while (rs.next()) {
                        long ts = rs.getTimestamp(1).getTime();
                        String v;
                        double d = rs.getDouble(2);
                        boolean isNull = rs.wasNull();
                        if (filter.active() && (isNull || !filter.passes(d))) {
                            continue;
                        }
                        v = isNull ? "" : Double.toString(d);
                        if ("epoch".equals(timeMode)) {
                            w.print(ts);
                        } else if ("both".equals(timeMode)) {
                            w.print(rs.getTimestamp(1).toInstant().toString());
                            w.print(';');
                            w.print(ts);
                        } else {
                            w.print(rs.getTimestamp(1).toInstant().toString());
                        }
                        w.print(';');
                        w.print(v);
                        w.print('\n');
                        if ((++n & 4095) == 0) {
                            w.flush();
                            if (w.checkError()) {
                                break;
                            }
                        }
                    }
                }
            }
            out.finish();
            if (from > 0 || to > 0) {
                pg.commit();
            }
        }
    }

    /** CSV всего тренда напрямую из WebCTRL, окнами, без архива. */
    private void exportLive(HttpServletRequest req, HttpServletResponse resp, String id) throws IOException {
        ProbeJob pj = ProbeJob.current();
        ArchiveJob aj = ArchiveJob.current();
        if ((pj != null && pj.isRunning()) || (aj != null && aj.isRunning())) {
            writeJson(resp, "{\"ok\":false,\"error\":\"идёт замер или сбор архива — экспорт недоступен\"}");
            return;
        }
        try {
            int windowHours = ArchiveJob.WINDOW_HOURS;
            String name = id;
            for (SelectedStore.Entry e : SelectedStore.list(outputDir())) {
                if (e.id.equals(id)) {
                    name = e.name;
                    break;
                }
            }
            SystemConnection conn = DirectAccess.getDirectAccess().getRootSystemConnection();
            long[] bounds = TrendCsv.bounds(conn, id);
            long[] range = requestedRange(req);
            long from = range[0] > 0 ? range[0] : bounds[0];
            long to = (range[1] > 0 && range[1] < bounds[1]) ? range[1] : bounds[1];
            if (from < bounds[0]) {
                from = bounds[0];
            }
            if (bounds[0] <= 0 || from <= 0 || to <= 0 || to < from) {
                writeJson(resp, "{\"ok\":false,\"error\":\"у тренда нет данных или неверный диапазон\"}");
                return;
            }

            String timeMode = TrendCsv.normalize(req.getParameter("time"));
            TrendCsv.ValueFilter filter = filterFrom(req);
            resp.setHeader("X-TrendExport-time", timeMode);
            CsvOut out = openCsv(req, resp, name, from, to);
            PrintWriter w = out.writer;
            w.print(TrendCsv.header(timeMode));
            w.flush();

            long window = windowHours * 3600_000L;
            long cursor = from;
            while (cursor <= to) {
                long end = Math.min(cursor + window - 1, to);
                String chunk = TrendCsv.readWindow(conn, id, cursor, end, timeMode, filter);
                if (!chunk.isEmpty()) {
                    w.print(chunk);
                    w.flush();
                    if (w.checkError()) {
                        break;
                    }
                }
                cursor = end + 1;
            }
            out.finish();
        } catch (Exception e) {
            if (!resp.isCommitted()) {
                writeJson(resp, "{\"ok\":false,\"error\":" + Json.q(String.valueOf(e)) + "}");
            } else {
                System.err.println("[TrendExport] export live: " + e);
            }
        }
    }

    /** Результат openCsv: поток и, если включён gzip, поток для его корректного завершения. */
    private static final class CsvOut {
        PrintWriter writer;
        GZIPOutputStream gzip;

        void finish() throws IOException {
            writer.flush();
            if (gzip != null) {
                gzip.finish();
                gzip.flush();
            }
        }
    }

    private CsvOut openCsv(HttpServletRequest req, HttpServletResponse resp, String name,
                            long from, long to) throws IOException {
        boolean gz = boolParam(req, "gzip", false);
        resp.setContentType(gz ? "application/gzip" : "text/csv; charset=UTF-8");
        resp.setHeader("Cache-Control", "no-store");
        // Диагностика: по этим заголовкам видно, какой диапазон реально ушёл в выгрузку.
        resp.setHeader("X-TrendExport-From", from > 0 ? Instant.ofEpochMilli(from).toString() : "");
        resp.setHeader("X-TrendExport-To", to > 0 ? Instant.ofEpochMilli(to).toString() : "");
        resp.setHeader("X-TrendExport-days", req.getParameter("days") == null ? "" : req.getParameter("days"));
        String base = (name == null || name.isEmpty()) ? "trend" : name;
        base = base.replaceAll("[\\\\/:*?\"<>|\\s]+", "_");
        if (base.length() > 60) {
            base = base.substring(0, 60);
        }
        String span = "_all";
        if (from > 0 || to > 0) {
            span = "_" + dateCompact(from) + "_" + dateCompact(to);
        }
        String fname = base + span + (gz ? ".csv.gz" : ".csv");
        String fallback = "trend" + span + (gz ? ".csv.gz" : ".csv");
        String enc = URLEncoder.encode(fname, StandardCharsets.UTF_8).replace("+", "%20");
        resp.setHeader("Content-Disposition", "attachment; filename=\"" + fallback + "\"; filename*=UTF-8''" + enc);
        CsvOut out = new CsvOut();
        OutputStream os = resp.getOutputStream();
        if (gz) {
            out.gzip = new GZIPOutputStream(os);
            os = out.gzip;
        }
        out.writer = new PrintWriter(new OutputStreamWriter(os, StandardCharsets.UTF_8));
        return out;
    }

    private static String dateCompact(long ms) {
        if (ms <= 0) {
            return "all";
        }
        return java.time.LocalDate.ofInstant(Instant.ofEpochMilli(ms), java.time.ZoneOffset.UTC)
                .format(java.time.format.DateTimeFormatter.ofPattern("yyyyMMdd"));
    }

    /**
     * Диапазон выгрузки: from/to (epoch-мс, yyyy-MM-dd, dd.MM.yyyy, локальное дата-время)
     * или days=N (последние N суток от «сейчас»; days=0 — весь тренд).
     * Если период не задан вообще — ошибка (защита от случайной выгрузки всего тренда).
     */
    private static long[] requestedRange(HttpServletRequest req) {
        long from = parseDateStrict(req.getParameter("from"));
        String toRaw = req.getParameter("to");
        long to = parseDateStrict(toRaw);
        if (to > 0 && isDateOnly(toRaw)) {
            // «по дату» без времени — включительно до конца суток
            to += 86_399_999L;
        }
        String daysRaw = req.getParameter("days");
        boolean haveDays = daysRaw != null && !trim(daysRaw).isEmpty();
        int days = 0;
        if (haveDays) {
            try {
                days = Integer.parseInt(trim(daysRaw));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("days не число: " + daysRaw);
            }
            if (days < 0) {
                throw new IllegalArgumentException("days должен быть >= 0");
            }
            if (from <= 0 && days > 0) {
                from = System.currentTimeMillis() - days * 86_400_000L;
                if (to <= 0) {
                    to = System.currentTimeMillis();
                }
            }
        }
        if (from > 0 && to > 0 && to < from) {
            throw new IllegalArgumentException("to < from");
        }
        boolean explicitAll = haveDays || boolParam(req, "all", false);
        if (from <= 0 && to <= 0 && !explicitAll) {
            throw new IllegalArgumentException("укажите период: days=N (0 — весь тренд) или from/to");
        }
        return new long[]{from, to};
    }

    private static boolean isDateOnly(String raw) {
        String v = trim(raw);
        return v.matches("\\d{4}-\\d{2}-\\d{2}") || v.matches("\\d{1,2}\\.\\d{1,2}\\.\\d{4}");
    }

    /** Фильтр значений для CSV: vmode=all|out|in, vmin, vmax (для аналоговых трендов). */
    private static TrendCsv.ValueFilter filterFrom(HttpServletRequest req) {
        TrendCsv.ValueFilter f = new TrendCsv.ValueFilter();
        f.vmin = parseDouble(req.getParameter("vmin"));
        f.vmax = parseDouble(req.getParameter("vmax"));
        String mode = lower(req.getParameter("vmode"));
        if ("out".equals(mode) || "in".equals(mode) || "all".equals(mode)) {
            f.mode = mode;
        } else {
            f.mode = (f.vmin != null || f.vmax != null) ? "out" : "all";
        }
        if (f.vmin != null && f.vmax != null && f.vmin > f.vmax) {
            throw new IllegalArgumentException("vmin > vmax");
        }
        return f;
    }

    private static Double parseDouble(String raw) {
        String v = trim(raw).replace(',', '.');
        if (v.isEmpty()) {
            return null;
        }
        try {
            return Double.valueOf(v);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("не число: " + raw);
        }
    }

    private static long parseDateStrict(String raw) {
        String v = trim(raw);
        if (v.isEmpty()) {
            return 0;
        }
        long ms = parseDate(v);
        if (ms <= 0) {
            throw new IllegalArgumentException("непонятная дата: " + v);
        }
        return ms;
    }

    // ======================= настройки трендов =======================

    private void selectedUpdate(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String id = trim(req.getParameter("id"));
        if (id.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"не задан id\"}");
            return;
        }
        Boolean enabled = boolParamObj(req, "enabled");
        List<SelectedStore.Entry> list = SelectedStore.update(outputDir(), id, enabled);
        writeJson(resp, SelectedStore.toJson(list));
    }

    // ======================= PostgreSQL =======================

    private void pgGet(HttpServletResponse resp) throws IOException {
        PgConfig.Config c = PgConfig.load(outputDir());
        writeJson(resp, "{\"ok\":true,\"url\":" + Json.q(c.url)
                + ",\"user\":" + Json.q(c.user)
                + ",\"passwordSet\":" + (!c.password.isEmpty())
                + ",\"retentionDays\":" + c.retentionDays + "}");
    }

    private void pgSave(HttpServletRequest req, HttpServletResponse resp) throws IOException {
        String url = trim(req.getParameter("url"));
        if (url.isEmpty()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"не задан URL\"}");
            return;
        }
        String user = trim(req.getParameter("user"));
        String pass = req.getParameter("password");
        if (pass != null && pass.isEmpty()) {
            pass = null; // пустое поле — не менять сохранённый пароль
        }
        PgConfig.save(outputDir(), url, user, pass, intParamObj(req, "retentionDays"));
        writeJson(resp, "{\"ok\":true}");
    }

    private void pgTest(HttpServletResponse resp) throws IOException {
        PgConfig.Config c = PgConfig.load(outputDir());
        try (Connection conn = DriverManager.getConnection(c.url, c.user, c.password)) {
            String version = "";
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("select version()")) {
                if (rs.next()) {
                    version = rs.getString(1);
                }
            }
            writeJson(resp, "{\"ok\":true,\"version\":" + Json.q(version) + "}");
        } catch (Exception e) {
            writeJson(resp, "{\"ok\":false,\"error\":" + Json.q(String.valueOf(e)) + "}");
        }
    }

    private void pgInit(HttpServletResponse resp) throws IOException {
        PgConfig.Config c = PgConfig.load(outputDir());
        try (Connection conn = DriverManager.getConnection(c.url, c.user, c.password)) {
            conn.setAutoCommit(false);
            ArchiveSchema.ensure(conn);
            conn.commit();
            writeJson(resp, "{\"ok\":true}");
        } catch (Exception e) {
            writeJson(resp, "{\"ok\":false,\"error\":" + Json.q(String.valueOf(e)) + "}");
        }
    }

    // ======================= архив =======================

    private void archiveStart(HttpServletResponse resp) throws IOException {
        ProbeJob probe = ProbeJob.current();
        if (probe != null && probe.isRunning()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"идёт замер, сбор архива недоступен\"}");
            return;
        }
        ArchiveJob job = new ArchiveJob(outputDir(), 0.70);
        ArchiveJob started = ArchiveJob.start(job);
        if (started == null) {
            writeJson(resp, "{\"ok\":false,\"error\":\"сбор архива уже идёт\"}");
            return;
        }
        writeJson(resp, "{\"ok\":true,\"run\":" + started.toJson() + "}");
    }

    private void archiveStop(HttpServletResponse resp) throws IOException {
        ArchiveJob job = ArchiveJob.current();
        if (job != null) {
            job.requestStop();
        }
        writeJson(resp, "{\"ok\":true}");
    }

    private void archiveStatus(HttpServletResponse resp) throws IOException {
        ArchiveJob job = ArchiveJob.current();
        if (job == null) {
            writeJson(resp, "{\"ok\":true,\"idle\":true}");
            return;
        }
        writeJson(resp, "{\"ok\":true,\"run\":" + job.toJson() + "}");
    }

    /** Однократная миграция старого сырого архива sample в почасовой sample_hour. */
    private void archiveMigrate(HttpServletResponse resp) throws IOException {
        ArchiveJob job = ArchiveJob.current();
        if (job != null && job.isRunning()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"идёт сбор архива — дождитесь остановки\"}");
            return;
        }
        ProbeJob probe = ProbeJob.current();
        if (probe != null && probe.isRunning()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"идёт замер — дождитесь остановки\"}");
            return;
        }
        PgConfig.Config c = PgConfig.load(outputDir());
        try (Connection pg = DriverManager.getConnection(c.url, c.user, c.password)) {
            pg.setAutoCommit(false);
            ArchiveSchema.ensure(pg);
            pg.commit();
            writeJson(resp, ArchiveMigrate.migrate(pg));
        } catch (Exception e) {
            writeJson(resp, "{\"ok\":false,\"error\":" + Json.q(String.valueOf(e)) + "}");
        }
    }

    /** Пересчитать уже собранные почасовые ряды по сохранённым raw_value. */
    private void archiveReclean(HttpServletResponse resp) throws IOException {
        ArchiveJob job = ArchiveJob.current();
        if (job != null && job.isRunning()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"идёт сбор архива — дождитесь остановки\"}");
            return;
        }
        ProbeJob probe = ProbeJob.current();
        if (probe != null && probe.isRunning()) {
            writeJson(resp, "{\"ok\":false,\"error\":\"идёт замер — дождитесь остановки\"}");
            return;
        }
        PgConfig.Config c = PgConfig.load(outputDir());
        try (Connection pg = DriverManager.getConnection(c.url, c.user, c.password)) {
            pg.setAutoCommit(false);
            ArchiveSchema.ensure(pg);
            pg.commit();
            writeJson(resp, ArchiveReclean.reclean(pg));
        } catch (Exception e) {
            writeJson(resp, "{\"ok\":false,\"error\":" + Json.q(String.valueOf(e)) + "}");
        }
    }

    // ======================= вспомогательное =======================

    private static Integer intParamObj(HttpServletRequest req, String name) {
        String v = trim(req.getParameter(name));
        if (v.isEmpty()) {
            return null;
        }
        try {
            return Integer.parseInt(v);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Boolean boolParamObj(HttpServletRequest req, String name) {
        String v = lower(req.getParameter(name));
        if (v.isEmpty()) {
            return null;
        }
        return "1".equals(v) || "true".equals(v) || "on".equals(v) || "yes".equals(v);
    }

    private File outputDir() {
        String dir = (String) getServletContext().getAttribute("webapp.data.dir");
        if (dir == null) {
            dir = System.getProperty("webapp.data.dir");
        }
        if (dir == null || dir.isEmpty()) {
            dir = System.getProperty("java.io.tmpdir");
        }
        File base = new File(dir);
        File out = new File(base, "TrendExport");
        boolean fresh = !out.isDirectory();
        if (fresh && !out.mkdirs()) {
            System.err.println("[TrendExport] не удалось создать " + out);
        }
        if (fresh) {
            // Перенос данных от прежнего имени аддона TrendProbe (если есть).
            copyOldData(new File(base, "TrendProbe"), out);
            if (base.getParentFile() != null) {
                copyOldData(new File(base.getParentFile(), "TrendProbe"), out);
            }
        }
        return out;
    }

    private static void copyOldData(File oldDir, File newDir) {
        if (oldDir == null || !oldDir.isDirectory() || oldDir.equals(newDir) || !newDir.isDirectory()) {
            return;
        }
        File[] files = oldDir.listFiles();
        if (files == null) {
            return;
        }
        for (File f : files) {
            if (!f.isFile()) {
                continue;
            }
            try {
                java.nio.file.Files.copy(f.toPath(), new File(newDir, f.getName()).toPath(),
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            } catch (Exception ignored) {
            }
        }
    }

    private static void writeJson(HttpServletResponse resp, String json) throws IOException {
        resp.setContentType("application/json; charset=UTF-8");
        resp.setHeader("Cache-Control", "no-store");
        PrintWriter w = resp.getWriter();
        w.write(json);
        w.flush();
    }

    private static String trim(String s) {
        return s == null ? "" : s.trim();
    }

    private static String lower(String s) {
        return trim(s).toLowerCase(Locale.ROOT);
    }

    private static int intParam(HttpServletRequest req, String name, int def) {
        try {
            String v = trim(req.getParameter(name));
            return v.isEmpty() ? def : Integer.parseInt(v);
        } catch (NumberFormatException e) {
            return def;
        }
    }

    private static double doubleParam(HttpServletRequest req, String name, double def) {
        try {
            String v = trim(req.getParameter(name));
            return v.isEmpty() ? def : Double.parseDouble(v.replace(',', '.'));
        } catch (NumberFormatException e) {
            return def;
        }
    }

    private static boolean boolParam(HttpServletRequest req, String name, boolean def) {
        String v = lower(req.getParameter(name));
        if (v.isEmpty()) {
            return def;
        }
        return "1".equals(v) || "true".equals(v) || "on".equals(v) || "yes".equals(v);
    }

    /** Понимает epoch-мс, yyyy-MM-dd[THH:mm], dd.MM.yyyy[ HH:mm]; локальная зона сервера. */
    static long parseDate(String value) {
        String v = trim(value);
        if (v.isEmpty()) {
            return 0;
        }
        if (v.matches("\\d{10,}")) {
            return Long.parseLong(v);
        }
        try {
            LocalDateTime dt;
            if (v.matches("\\d{1,2}\\.\\d{1,2}\\.\\d{4}")) {
                dt = LocalDate.parse(v, DateTimeFormatter.ofPattern("d.M.yyyy")).atStartOfDay();
            } else if (v.matches("\\d{1,2}\\.\\d{1,2}\\.\\d{4}[ T]\\d{1,2}:\\d{2}")) {
                dt = LocalDateTime.parse(v.replace('T', ' '), DateTimeFormatter.ofPattern("d.M.yyyy H:mm"));
            } else {
                dt = v.length() <= 10 ? LocalDate.parse(v).atStartOfDay() : LocalDateTime.parse(v);
            }
            return dt.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        } catch (DateTimeParseException e) {
            return 0;
        }
    }
}
