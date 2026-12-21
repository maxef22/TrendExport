package com.controlj.addon.trendprobe;

import com.controlj.green.addonsupport.access.FindDirection;
import com.controlj.green.addonsupport.access.Location;
import com.controlj.green.addonsupport.access.ReadAction;
import com.controlj.green.addonsupport.access.SystemAccess;
import com.controlj.green.addonsupport.access.SystemConnection;
import com.controlj.green.addonsupport.access.SystemTree;
import com.controlj.green.addonsupport.access.Tree;
import com.controlj.green.addonsupport.access.aspect.TrendSource;
import com.controlj.green.addonsupport.access.util.Acceptors;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Каталог целевых трендов, найденных в дереве WebCTRL. Это только структура
 * (площадка → KPI → *.EL.METERS → группа → счётчик → тренд), без чтения истории.
 *
 * Отбор: прямой потомок корня (площадка), у него потомок KPI, у KPI — *.EL.METER
 * (встречается и *.EL.METERS, и *.EL.METER); во всём поддереве этого узла ищем тренды
 * CONSUMPTION TOTAL FIELD (cons_total_field_tn).
 * Служебные верхнеуровневые узлы и PUSHKINO LC пропускаются; группы E2000/E2100 — тоже.
 *
 * Файл: webapp_data/TrendExport/tree-catalog.txt; поля через табуляцию.
 */
final class TreeCatalog {

    private static final String FILE_NAME = "tree-catalog.txt";
    private static final String TARGET_NAME = "CONSUMPTION TOTAL FIELD";
    private static final String TARGET_SUFFIX = ":cons_total_field_tn";
    private static final Object LOCK = new Object();

    /** Верхнеуровневые узлы, которые не являются площадками для сбора. */
    private static final Set<String> SKIP_SITES = new LinkedHashSet<String>();

    /** Коды групп, которые нас сейчас не интересуют. */
    private static final Set<String> SKIP_GROUPS = new LinkedHashSet<String>();

    private static final Map<String, String> GROUP_LABELS = new HashMap<String, String>();

    static {
        Collections.addAll(SKIP_SITES, "PUSHKINO LC", "KPI PIVOT TABLE", "Региональные",
                "WEATHER", "Тепловая карта", "Grafana In Fail", "Grafana No Change");
        Collections.addAll(SKIP_GROUPS, "E2000", "E2100");

        GROUP_LABELS.put("E1000", "Объем потребления");
        GROUP_LABELS.put("E1100", "Промышленный холод");
        GROUP_LABELS.put("E1200", "Пекарня");
        GROUP_LABELS.put("E1300", "Мясной цех");
        GROUP_LABELS.put("E1400", "Рыбный цех");
        GROUP_LABELS.put("E1500", "Ресторан, кулинария");
        GROUP_LABELS.put("E1600", "Мясная лавка, фудкорд, хлебная лавка");
        GROUP_LABELS.put("E1700", "Внутреннее освещение");
        GROUP_LABELS.put("E1750", "Наружное освещение");
        GROUP_LABELS.put("E1800", "Вентиляция");
        GROUP_LABELS.put("E1850", "Кондиционирование");
        GROUP_LABELS.put("E1900", "Прочие потребители");
    }

    static final class Entry {
        String site = "";
        String groupCode = "";
        String groupLabel = "";
        String groupNode = "";
        String meterId = "";
        String meterName = "";
        String trendId = "";
        String trendName = "";
        String trendPath = "";
    }

    static final class Catalog {
        long scannedAt;
        String root = "";
        List<Entry> entries = new ArrayList<Entry>();

        /** Для тестов и пересборки сводки. */
        Catalog copy() {
            Catalog c = new Catalog();
            c.scannedAt = scannedAt;
            c.root = root;
            c.entries = new ArrayList<Entry>(entries);
            return c;
        }
    }

    private static final class Ref {
        String id = "";
        String name = "";
    }

    private static final class GroupAgg {
        String code = "";
        String label = "";
        String node = "";
        final Set<String> meters = new LinkedHashSet<String>();
        int trends;
    }

    private static final class SiteAgg {
        String name = "";
        int trends;
        final Map<String, GroupAgg> groups = new LinkedHashMap<String, GroupAgg>();
    }

    private TreeCatalog() {
    }

    // ======================= сканирование =======================

    /**
     * Проходит дерево и сохраняет каталог. Возвращает JSON-сводку для интерфейса.
     * История трендов не читается.
     */
    static String scan(SystemConnection conn, File dir) throws Exception {
        final List<Entry> entries = new ArrayList<Entry>();
        final String[] rootName = {""};

        conn.runReadAction(new ReadAction() {
            @Override
            public void execute(SystemAccess access) throws Exception {
                Tree geo = access.getTree(SystemTree.Geographic);
                Location root = geo.getRoot();
                rootName[0] = displayName(root);

                Map<String, Entry> seen = new LinkedHashMap<String, Entry>();
                List<Ref> siteRefs = children(root);
                for (Ref siteRef : siteRefs) {
                    String siteName = siteRef.name.trim();
                    if (siteName.isEmpty() || isSkippedSite(siteName)) {
                        continue;
                    }
                    Location site = resolve(geo, siteRef.id);
                    if (site == null) {
                        continue;
                    }

                    Ref kpiRef = null;
                    for (Ref r : children(site)) {
                        if ("KPI".equalsIgnoreCase(r.name.trim())) {
                            kpiRef = r;
                            break;
                        }
                    }
                    if (kpiRef == null) {
                        continue; // служебный верхнеуровневый узел
                    }
                    Location kpi = resolve(geo, kpiRef.id);
                    if (kpi == null) {
                        continue;
                    }

                    for (Ref meterTypeRef : children(kpi)) {
                        String mtName = meterTypeRef.name.trim().toUpperCase();
                        if (!mtName.endsWith(".EL.METERS") && !mtName.endsWith(".EL.METER")) {
                            continue;
                        }
                        Location meterType = resolve(geo, meterTypeRef.id);
                        if (meterType == null) {
                            continue;
                        }
                        java.util.Collection<TrendSource> sources;
                        try {
                            sources = meterType.find(TrendSource.class, Acceptors.acceptAll(),
                                    FindDirection.DOWN);
                        } catch (Throwable e) {
                            continue;
                        }
                        for (TrendSource ts : sources) {
                            try {
                                Location loc = ts.getLocation();
                                if (loc == null) {
                                    continue;
                                }
                                String trendName = displayName(loc);
                                String trendId = persistentId(loc);
                                if (!isTarget(trendName, trendId)) {
                                    continue;
                                }
                                Entry e = entryFor(siteName, loc, trendName, trendId,
                                        displayPath(loc));
                                if (e == null) {
                                    continue;
                                }
                                String key = !trendId.isEmpty() ? trendId : e.trendPath;
                                if (!seen.containsKey(key)) {
                                    seen.put(key, e);
                                }
                            } catch (Throwable ignored) {
                                // один проблемный тренд не должен ломать каталог
                            }
                        }
                    }
                }
                entries.addAll(seen.values());
            }
        });

        Collections.sort(entries, new Comparator<Entry>() {
            @Override
            public int compare(Entry a, Entry b) {
                int c = safe(a.site).compareToIgnoreCase(safe(b.site));
                if (c != 0) {
                    return c;
                }
                c = safe(a.groupCode).compareToIgnoreCase(safe(b.groupCode));
                if (c != 0) {
                    return c;
                }
                c = safe(a.meterName).compareToIgnoreCase(safe(b.meterName));
                if (c != 0) {
                    return c;
                }
                return safe(a.trendPath).compareToIgnoreCase(safe(b.trendPath));
            }
        });

        Catalog c = new Catalog();
        c.scannedAt = System.currentTimeMillis();
        c.root = rootName[0];
        c.entries = entries;
        synchronized (LOCK) {
            save(dir, c);
        }
        return toJson(c);
    }

    private static boolean isSkippedSite(String name) {
        for (String s : SKIP_SITES) {
            if (s.equalsIgnoreCase(name)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isTarget(String trendName, String trendId) {
        if (trendId != null && trendId.endsWith(TARGET_SUFFIX)) {
            return true;
        }
        return trendName != null && TARGET_NAME.equalsIgnoreCase(trendName.trim());
    }

    private static Entry entryFor(String siteName, Location trendLoc, String trendName,
                                  String trendId, String trendPath) {
        String meterName = "";
        String meterId = "";
        String groupNode = "";
        try {
            Location meter = trendLoc.getParent();
            if (meter != null) {
                meterName = displayName(meter);
                meterId = persistentId(meter);
                Location group = meter.getParent();
                if (group != null) {
                    groupNode = displayName(group);
                }
            }
        } catch (Throwable ignored) {
        }
        if (meterName.isEmpty() || groupNode.isEmpty()) {
            String[] seg = trendPath == null ? new String[0] : trendPath.split(" / ");
            if (seg.length >= 2 && meterName.isEmpty()) {
                meterName = seg[seg.length - 2];
            }
            if (seg.length >= 3 && groupNode.isEmpty()) {
                groupNode = seg[seg.length - 3];
            }
        }
        String groupCode = groupCode(groupNode);
        if (groupCode.isEmpty() || SKIP_GROUPS.contains(groupCode)) {
            return null;
        }
        Entry e = new Entry();
        e.site = siteName;
        e.groupCode = groupCode;
        e.groupLabel = safe(GROUP_LABELS.get(groupCode));
        e.groupNode = groupNode;
        e.meterId = meterId;
        e.meterName = meterName;
        e.trendId = safe(trendId);
        e.trendName = safe(trendName);
        e.trendPath = safe(trendPath);
        return e;
    }

    private static String groupCode(String groupNode) {
        String s = safe(groupNode).trim();
        int dot = s.lastIndexOf('.');
        if (dot >= 0) {
            s = s.substring(dot + 1);
        }
        return s.trim().toUpperCase();
    }

    // ======================= сводка для интерфейса =======================

    static String toJson(Catalog c) {
        if (c == null || c.entries.isEmpty()) {
            return "{\"ok\":true,\"empty\":true}";
        }
        Map<String, SiteAgg> sites = new LinkedHashMap<String, SiteAgg>();
        Map<String, GroupAgg> groups = new LinkedHashMap<String, GroupAgg>();
        Set<String> meters = new LinkedHashSet<String>();

        for (Entry e : c.entries) {
            String siteName = safe(e.site);
            SiteAgg sa = sites.get(siteName);
            if (sa == null) {
                sa = new SiteAgg();
                sa.name = siteName;
                sites.put(siteName, sa);
            }
            String gkey = siteName + "\u0001" + safe(e.groupCode) + "\u0001" + safe(e.groupNode);
            GroupAgg ga = groups.get(gkey);
            if (ga == null) {
                ga = new GroupAgg();
                ga.code = safe(e.groupCode);
                ga.label = safe(e.groupLabel);
                ga.node = safe(e.groupNode);
                groups.put(gkey, ga);
            }
            String meterKey = !e.meterId.isEmpty()
                    ? e.meterId
                    : siteName + "\u0001" + e.groupNode + "\u0001" + e.meterName;
            ga.meters.add(meterKey);
            ga.trends++;
            meters.add(meterKey);
            sa.trends++;
            GroupAgg sga = sa.groups.get(gkey);
            if (sga == null) {
                sga = new GroupAgg();
                sga.code = ga.code;
                sga.label = ga.label;
                sga.node = ga.node;
                sa.groups.put(gkey, sga);
            }
            sga.meters.add(meterKey);
            sga.trends++;
        }

        StringBuilder sb = new StringBuilder(4096);
        sb.append("{\"ok\":true");
        sb.append(",\"scannedAt\":").append(Json.q(Instant.ofEpochMilli(c.scannedAt).toString()));
        sb.append(",\"root\":").append(Json.q(safe(c.root)));
        sb.append(",\"siteCount\":").append(sites.size());
        sb.append(",\"groupCount\":").append(groups.size());
        sb.append(",\"meterCount\":").append(meters.size());
        sb.append(",\"trendCount\":").append(c.entries.size());
        sb.append(",\"sites\":[");
        int si = 0;
        for (SiteAgg sa : sites.values()) {
            if (si++ > 0) {
                sb.append(',');
            }
            int siteMeters = 0;
            for (GroupAgg g : sa.groups.values()) {
                siteMeters += g.meters.size();
            }
            sb.append("{\"name\":").append(Json.q(sa.name));
            sb.append(",\"meters\":").append(siteMeters);
            sb.append(",\"trends\":").append(sa.trends);
            sb.append(",\"groups\":[");
            int gi = 0;
            for (GroupAgg g : sa.groups.values()) {
                if (gi++ > 0) {
                    sb.append(',');
                }
                sb.append("{\"code\":").append(Json.q(g.code));
                sb.append(",\"label\":").append(Json.q(g.label));
                sb.append(",\"node\":").append(Json.q(g.node));
                sb.append(",\"meters\":").append(g.meters.size());
                sb.append(",\"trends\":").append(g.trends);
                sb.append('}');
            }
            sb.append("]}");
        }
        sb.append("]}");
        return sb.toString();
    }

    // ======================= файл =======================

    static Catalog load(File dir) {
        synchronized (LOCK) {
            Catalog c = new Catalog();
            File file = new File(dir, FILE_NAME);
            c.scannedAt = file.exists() ? file.lastModified() : 0L;
            if (!file.isFile()) {
                return c;
            }
            try (BufferedReader r = new BufferedReader(new InputStreamReader(
                    new FileInputStream(file), StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    if (line.startsWith("# scanned=")) {
                        try {
                            c.scannedAt = Long.parseLong(line.substring("# scanned=".length()).trim());
                        } catch (Exception ignored) {
                        }
                        continue;
                    }
                    if (line.startsWith("# root=")) {
                        c.root = line.substring("# root=".length()).trim();
                        continue;
                    }
                    if (line.isEmpty() || line.startsWith("#")) {
                        continue;
                    }
                    String[] p = line.split("\t", -1);
                    if (p.length < 9) {
                        continue;
                    }
                    Entry e = new Entry();
                    e.site = unescape(p[0]);
                    e.groupCode = unescape(p[1]);
                    e.groupLabel = unescape(p[2]);
                    e.groupNode = unescape(p[3]);
                    e.meterId = unescape(p[4]);
                    e.meterName = unescape(p[5]);
                    e.trendId = unescape(p[6]);
                    e.trendName = unescape(p[7]);
                    e.trendPath = unescape(p[8]);
                    c.entries.add(e);
                }
            } catch (IOException e) {
                System.err.println("[TrendExport] не удалось прочитать каталог " + file + ": " + e.getMessage());
            }
            return c;
        }
    }

    private static void save(File dir, Catalog c) {
        if (!dir.exists() && !dir.mkdirs()) {
            System.err.println("[TrendExport] не удалось создать " + dir);
            return;
        }
        File file = new File(dir, FILE_NAME);
        File tmp = new File(dir, FILE_NAME + ".tmp");
        try (BufferedWriter w = new BufferedWriter(new OutputStreamWriter(
                new FileOutputStream(tmp), StandardCharsets.UTF_8))) {
            w.write("# TrendExport tree catalog");
            w.newLine();
            w.write("# scanned=" + c.scannedAt);
            w.newLine();
            w.write("# root=" + safe(c.root));
            w.newLine();
            for (Entry e : c.entries) {
                w.write(escape(e.site));
                w.write('\t');
                w.write(escape(e.groupCode));
                w.write('\t');
                w.write(escape(e.groupLabel));
                w.write('\t');
                w.write(escape(e.groupNode));
                w.write('\t');
                w.write(escape(e.meterId));
                w.write('\t');
                w.write(escape(e.meterName));
                w.write('\t');
                w.write(escape(e.trendId));
                w.write('\t');
                w.write(escape(e.trendName));
                w.write('\t');
                w.write(escape(e.trendPath));
                w.newLine();
            }
        } catch (IOException e) {
            System.err.println("[TrendExport] не удалось записать каталог " + tmp + ": " + e.getMessage());
            return;
        }
        try {
            Files.move(tmp.toPath(), file.toPath(), StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException e) {
            System.err.println("[TrendExport] не удалось заменить " + file + ": " + e.getMessage());
        }
    }

    // ======================= WebCTRL-хелперы =======================

    private static List<Ref> children(Location loc) {
        List<Ref> out = new ArrayList<Ref>();
        try {
            java.util.Collection<Location> ch = loc.getChildren();
            if (ch != null) {
                for (Location c : ch) {
                    Ref r = new Ref();
                    r.id = persistentId(c);
                    r.name = displayName(c);
                    out.add(r);
                }
            }
        } catch (Throwable ignored) {
        }
        return out;
    }

    private static Location resolve(Tree geo, String id) {
        if (id == null || id.isEmpty()) {
            return null;
        }
        try {
            return geo.resolve(id);
        } catch (Throwable e) {
            return null;
        }
    }

    private static String displayName(Location loc) {
        try {
            return safe(loc.getDisplayName());
        } catch (Throwable e) {
            return "";
        }
    }

    private static String displayPath(Location loc) {
        try {
            return safe(loc.getDisplayPath());
        } catch (Throwable e) {
            return "";
        }
    }

    private static String persistentId(Location loc) {
        try {
            return safe(loc.getPersistentLookupString(true));
        } catch (Throwable e) {
            return "";
        }
    }

    private static String safe(String s) {
        return s == null ? "" : s;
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
                        b.append('\\').append(n);
                }
            } else {
                b.append(c);
            }
        }
        return b.toString();
    }
}
