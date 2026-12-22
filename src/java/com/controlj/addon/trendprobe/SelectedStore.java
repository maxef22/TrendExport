package com.controlj.addon.trendprobe;

import com.controlj.green.addonsupport.access.Location;
import com.controlj.green.addonsupport.access.ReadAction;
import com.controlj.green.addonsupport.access.SystemAccess;
import com.controlj.green.addonsupport.access.SystemConnection;
import com.controlj.green.addonsupport.access.SystemTree;
import com.controlj.green.addonsupport.access.Tree;
import com.controlj.green.addonsupport.access.aspect.TrendSource;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Список выбранных трендов. Хранится в файле рядом с результатами замеров
 * (webapp_data/TrendExport/selected-trends.txt), переживает перезапуск WebCTRL.
 *
 * Имя/путь/тип/число сэмплов при добавлении берутся из системы, а не из браузера.
 * Формат файла: строки, поля через табуляцию; табуляция/перевод строки/слэш экранируются.
 */
final class SelectedStore {

    private static final String FILE_NAME = "selected-trends.txt";
    private static final Object LOCK = new Object();

    static final class Entry {
        String id = "";
        String name = "";
        String path = "";
        String kind = "";
        long samples;
        long addedAt;
        String note = "";
        /** Настройка архивации: включён ли тренд в сбор. Окно всегда 24 часа (общая константа). */
        boolean enabled = true;

        String toJson() {
            StringBuilder sb = new StringBuilder(256);
            sb.append('{');
            sb.append("\"id\":").append(Json.q(id)).append(',');
            sb.append("\"name\":").append(Json.q(name)).append(',');
            sb.append("\"path\":").append(Json.q(path)).append(',');
            sb.append("\"kind\":").append(Json.q(kind)).append(',');
            sb.append("\"samples\":").append(samples).append(',');
            sb.append("\"addedAt\":").append(Json.q(Instant.ofEpochMilli(addedAt).toString())).append(',');
            sb.append("\"note\":").append(Json.q(note)).append(',');
            sb.append("\"enabled\":").append(enabled);
            sb.append('}');
            return sb.toString();
        }
    }

    private SelectedStore() {
    }

    /** Список выбранных в порядке добавления. */
    static List<Entry> list(File dir) {
        synchronized (LOCK) {
            return load(dir);
        }
    }

    /** Резолвит тренд в системе и добавляет в список (повторно — не дублирует). */
    static List<Entry> add(File dir, SystemConnection conn, String query) throws Exception {
        final String[] fields = new String[4];
        final long[] samples = new long[1];
        final String q = query == null ? "" : query.trim();
        if (q.isEmpty()) {
            throw new IllegalArgumentException("не задан тренд");
        }
        conn.runReadAction(new ReadAction() {
            @Override
            public void execute(SystemAccess access) throws Exception {
                Tree geo = access.getTree(SystemTree.Geographic);
                Location loc = TrendFinder.resolve(geo, q);
                TrendSource ts = loc.getAspect(TrendSource.class);
                if (ts == null) {
                    throw new IllegalStateException("у точки нет аспекта TrendSource: " + loc.getDisplayPath());
                }
                fields[0] = loc.getPersistentLookupString(true);
                fields[1] = loc.getDisplayName();
                fields[2] = loc.getDisplayPath();
                fields[3] = String.valueOf(ts.getType());
                try {
                    samples[0] = ts.getNumberOfSamplesInDatabase();
                } catch (Exception ignored) {
                    samples[0] = 0;
                }
            }
        });

        Entry e = new Entry();
        e.id = fields[0] == null ? "" : fields[0];
        e.name = fields[1] == null ? "" : fields[1];
        e.path = fields[2] == null ? "" : fields[2];
        e.kind = fields[3] == null ? "" : fields[3];
        e.samples = samples[0];
        e.addedAt = System.currentTimeMillis();
        e.note = "";

        synchronized (LOCK) {
            List<Entry> list = load(dir);
            for (Entry x : list) {
                if (x.id.equals(e.id)) {
                    // уже есть — обновим снимок метаданных
                    x.name = e.name;
                    x.path = e.path;
                    x.kind = e.kind;
                    x.samples = e.samples;
                    save(dir, list);
                    return list;
                }
            }
            list.add(e);
            save(dir, list);
            return list;
        }
    }

    /** Добавляет в выбранные все тренды из каталога дерева (уже имеющиеся не дублирует). */
    static List<Entry> addCatalog(File dir, List<TreeCatalog.Entry> items) {
        synchronized (LOCK) {
            List<Entry> list = load(dir);
            Map<String, Entry> byId = new HashMap<String, Entry>();
            for (Entry x : list) {
                byId.put(x.id, x);
            }
            long now = System.currentTimeMillis();
            for (TreeCatalog.Entry c : items) {
                if (c == null || c.trendId == null || c.trendId.isEmpty()) {
                    continue;
                }
                Entry x = byId.get(c.trendId);
                if (x == null) {
                    x = new Entry();
                    x.id = c.trendId;
                    x.name = c.trendName == null ? "" : c.trendName;
                    x.path = c.trendPath == null ? "" : c.trendPath;
                    x.kind = "Analog";
                    x.samples = 0L;
                    x.addedAt = now;
                    x.note = "";
                    x.enabled = true;
                    list.add(x);
                    byId.put(x.id, x);
                } else {
                    if (x.name == null || x.name.isEmpty()) {
                        x.name = c.trendName == null ? "" : c.trendName;
                    }
                    if (x.path == null || x.path.isEmpty()) {
                        x.path = c.trendPath == null ? "" : c.trendPath;
                    }
                    if (x.kind == null || x.kind.isEmpty()) {
                        x.kind = "Analog";
                    }
                }
            }
            save(dir, list);
            return list;
        }
    }

    /** Включает только перечисленные id, остальные выключает. */
    static List<Entry> enableOnly(File dir, Set<String> enabledIds) {
        synchronized (LOCK) {
            List<Entry> list = load(dir);
            for (Entry x : list) {
                x.enabled = enabledIds.contains(x.id);
            }
            save(dir, list);
            return list;
        }
    }

    /** Включает все выбранные тренды. */
    static List<Entry> enableAll(File dir) {
        synchronized (LOCK) {
            List<Entry> list = load(dir);
            for (Entry x : list) {
                x.enabled = true;
            }
            save(dir, list);
            return list;
        }
    }

    static List<Entry> remove(File dir, String id) {
        String key = id == null ? "" : id.trim();
        synchronized (LOCK) {
            List<Entry> list = load(dir);
            List<Entry> out = new ArrayList<Entry>();
            for (Entry x : list) {
                if (!x.id.equals(key)) {
                    out.add(x);
                }
            }
            save(dir, out);
            return out;
        }
    }

    /** Меняет настройку архивации тренда: включён ли он в сбор (окно всегда 24 часа). */
    static List<Entry> update(File dir, String id, Boolean enabled) {
        String key = id == null ? "" : id.trim();
        synchronized (LOCK) {
            List<Entry> list = load(dir);
            for (Entry x : list) {
                if (!x.id.equals(key)) {
                    continue;
                }
                if (enabled != null) {
                    x.enabled = enabled;
                }
                save(dir, list);
                break;
            }
            return list;
        }
    }

    static String toJson(List<Entry> items) {
        StringBuilder sb = new StringBuilder(512);
        sb.append("{\"ok\":true,\"items\":[");
        for (int i = 0; i < items.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(items.get(i).toJson());
        }
        sb.append("]}");
        return sb.toString();
    }

    // ======================= файл =======================

    private static List<Entry> load(File dir) {
        List<Entry> out = new ArrayList<Entry>();
        File file = new File(dir, FILE_NAME);
        if (!file.isFile()) {
            return out;
        }
        try (BufferedReader r = new BufferedReader(new InputStreamReader(
                new FileInputStream(file), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                if (line.isEmpty() || line.startsWith("#")) {
                    continue;
                }
                String[] p = line.split("\t", -1);
                if (p.length < 7) {
                    continue;
                }
                Entry e = new Entry();
                e.id = unescape(p[0]);
                e.name = unescape(p[1]);
                e.path = unescape(p[2]);
                e.kind = unescape(p[3]);
                e.samples = parseLong(p[4]);
                e.addedAt = parseLong(p[5]);
                e.note = unescape(p[6]);
                if (p.length >= 8) {
                    e.enabled = "1".equals(p[7]);
                }
                out.add(e);
            }
        } catch (IOException e) {
            System.err.println("[TrendExport] не удалось прочитать " + file + ": " + e.getMessage());
        }
        return out;
    }

    private static void save(File dir, List<Entry> list) {
        if (!dir.exists() && !dir.mkdirs()) {
            System.err.println("[TrendExport] не удалось создать " + dir);
            return;
        }
        File file = new File(dir, FILE_NAME);
        File tmp = new File(dir, FILE_NAME + ".tmp");
        try (BufferedWriter w = new BufferedWriter(new OutputStreamWriter(
                new FileOutputStream(tmp), StandardCharsets.UTF_8))) {
            w.write("# id\tname\tpath\tkind\tsamples\taddedAt\tnote\tenabled\n");
            for (Entry e : list) {
                w.write(escape(e.id));
                w.write('\t');
                w.write(escape(e.name));
                w.write('\t');
                w.write(escape(e.path));
                w.write('\t');
                w.write(escape(e.kind));
                w.write('\t');
                w.write(Long.toString(e.samples));
                w.write('\t');
                w.write(Long.toString(e.addedAt));
                w.write('\t');
                w.write(escape(e.note));
                w.write('\t');
                w.write(e.enabled ? "1" : "0");
                w.write('\n');
            }
        } catch (IOException e) {
            System.err.println("[TrendExport] не удалось записать " + tmp + ": " + e.getMessage());
            return;
        }
        if (file.exists() && !file.delete()) {
            System.err.println("[TrendExport] не удалось заменить " + file);
            return;
        }
        if (!tmp.renameTo(file)) {
            System.err.println("[TrendExport] не удалось переименовать " + tmp);
        }
    }

    private static long parseLong(String s) {
        try {
            return Long.parseLong(s.trim());
        } catch (Exception e) {
            return 0;
        }
    }

    private static String escape(String s) {
        if (s == null) {
            return "";
        }
        StringBuilder b = new StringBuilder(s.length() + 4);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\\':
                    b.append("\\\\");
                    break;
                case '\t':
                    b.append("\\t");
                    break;
                case '\n':
                    b.append("\\n");
                    break;
                case '\r':
                    b.append("\\r");
                    break;
                default:
                    b.append(c);
            }
        }
        return b.toString();
    }

    private static String unescape(String s) {
        if (s == null || s.indexOf('\\') < 0) {
            return s == null ? "" : s;
        }
        StringBuilder b = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\\' && i + 1 < s.length()) {
                char n = s.charAt(++i);
                switch (n) {
                    case 't':
                        b.append('\t');
                        break;
                    case 'n':
                        b.append('\n');
                        break;
                    case 'r':
                        b.append('\r');
                        break;
                    case '\\':
                        b.append('\\');
                        break;
                    default:
                        b.append(n);
                }
            } else {
                b.append(c);
            }
        }
        return b.toString();
    }
}
