package com.controlj.addon.trendprobe;

import com.controlj.green.addonsupport.access.FindDirection;
import com.controlj.green.addonsupport.access.Location;
import com.controlj.green.addonsupport.access.ReadActionResult;
import com.controlj.green.addonsupport.access.SystemAccess;
import com.controlj.green.addonsupport.access.SystemConnection;
import com.controlj.green.addonsupport.access.SystemTree;
import com.controlj.green.addonsupport.access.Tree;
import com.controlj.green.addonsupport.access.aspect.TrendSource;
import com.controlj.green.addonsupport.access.util.Acceptors;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Locale;

/**
 * Работа с географическим деревом WebCTRL.
 *
 *  resolve() — то, что ввёл человек (DBID, путь, имя), превратить в Location;
 *  list()    — поиск трендов по имени (совместимость с прежней кнопкой «Найти»);
 *  node()    — один узел дерева: он сам, его дети и тренды непосредственно на нём;
 *  subtree() — тренды под выбранным узлом (с ограничением глубины).
 *
 * Своих read-action здесь нет: вызывающий код уже внутри runReadAction.
 */
final class TrendFinder {

    static final int MAX_VISITS = 20000;
    static final int MAX_DEPTH = 12;
    static final int MAX_CHILDREN = 2000;

    private TrendFinder() {
    }

    /** Узел обхода: Location + глубина (в Location глубины нет). */
    private static final class Node {
        final Location loc;
        final int depth;

        Node(Location loc, int depth) {
            this.loc = loc;
            this.depth = depth;
        }
    }

    // ======================= resolve =======================

    /**
     * Пытается разрезолвить запрос: сначала как есть (DBID/путь), потом обходом дерева
     * по отображаемому имени / reference name / концу пути.
     */
    static Location resolve(Tree geo, String query) {
        String q = query == null ? "" : query.trim();
        if (q.isEmpty()) {
            throw new IllegalArgumentException("не задан тренд (id/имя)");
        }
        try {
            return geo.resolve(q);
        } catch (Exception ignored) {
            // падаем в обход дерева ниже
        }

        Location found = search(geo, q, false);
        if (found == null) {
            throw new IllegalArgumentException("тренд не найден: " + q);
        }
        return found;
    }

    /** Обход в ширину до первого совпадения. anyLocation=false — только точки с TrendSource. */
    private static Location search(Tree geo, String query, boolean anyLocation) {
        String needle = query.toLowerCase(Locale.ROOT);
        Deque<Node> queue = new ArrayDeque<Node>();
        queue.add(new Node(geo.getRoot(), 0));
        int visited = 0;

        while (!queue.isEmpty() && visited < MAX_VISITS) {
            Node node = queue.poll();
            visited++;

            Location loc = node.loc;
            if (matches(loc, needle)) {
                if (anyLocation || hasTrend(loc)) {
                    return loc;
                }
            }

            if (node.depth >= MAX_DEPTH) {
                continue;
            }
            try {
                for (Location child : loc.getChildren()) {
                    queue.add(new Node(child, node.depth + 1));
                }
            } catch (Exception ignored) {
                // недоступная ветка — просто не раскрываем
            }
        }
        return null;
    }

    private static boolean matches(Location loc, String needle) {
        String name = safe(loc.getDisplayName());
        String ref = safe(loc.getReferenceName());
        String path = safe(loc.getDisplayPath());
        return name.toLowerCase(Locale.ROOT).equals(needle)
                || ref.toLowerCase(Locale.ROOT).equals(needle)
                || path.toLowerCase(Locale.ROOT).endsWith("/" + needle);
    }

    private static boolean hasTrend(Location loc) {
        try {
            return loc.hasAspect(TrendSource.class);
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Отбор тренда по маске: * — любая последовательность, ? — один символ.
     * Без * и ? маска трактуется как «содержит». Сравнение без учёта регистра
     * идёт по имени и по полному пути тренда.
     */
    private static boolean maskMatch(String mask, Location loc) {
        String m = mask == null ? "" : mask.trim();
        if (m.isEmpty()) {
            return true;
        }
        String lower = m.toLowerCase(Locale.ROOT);
        if (lower.indexOf('*') < 0 && lower.indexOf('?') < 0) {
            lower = "*" + lower + "*";
        }
        String regex = wildcardToRegex(lower);
        try {
            java.util.regex.Pattern p = java.util.regex.Pattern.compile(
                    regex, java.util.regex.Pattern.CASE_INSENSITIVE | java.util.regex.Pattern.DOTALL);
            return p.matcher(safe(loc.getDisplayName())).matches()
                    || p.matcher(safe(loc.getDisplayPath())).matches();
        } catch (Exception e) {
            return true;
        }
    }

    private static String wildcardToRegex(String mask) {
        StringBuilder b = new StringBuilder(mask.length() + 16);
        b.append('^');
        for (int i = 0; i < mask.length(); i++) {
            char c = mask.charAt(i);
            if (c == '*') {
                b.append(".*");
            } else if (c == '?') {
                b.append('.');
            } else if ("\\.[]{}()+-^$|".indexOf(c) >= 0) {
                b.append('\\').append(c);
            } else {
                b.append(c);
            }
        }
        b.append('$');
        return b.toString();
    }

    private static String safe(String s) {
        return s == null ? "" : s;
    }

    /** Безопасное получение имени: один «плохой» узел не должен ломать всё дерево. */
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

    private static final class Child {
        String id;
        String name;
        boolean hasTrend;
    }

    // ======================= дерево: один узел =======================

    /**
     * Узел дерева: сам узел, его родитель, непосредственные дети и тренды прямо на нём.
     * Детей не раскрываем — листать их будет пользователь (дерево строится по клику).
     */
    static String node(SystemConnection conn, final String nodeId) throws Exception {
        return conn.runReadAction(new ReadActionResult<String>() {
            @Override
            public String execute(SystemAccess access) throws Exception {
                Tree geo = access.getTree(SystemTree.Geographic);
                Location loc;
                if (nodeId == null || nodeId.trim().isEmpty()) {
                    loc = geo.getRoot();
                } else {
                    try {
                        loc = geo.resolve(nodeId.trim());
                    } catch (Exception e) {
                        return "{\"ok\":false,\"error\":" + Json.q("узел не найден: " + nodeId) + "}";
                    }
                }

                String parentId = "";
                try {
                    if (loc.hasParent()) {
                        parentId = persistentId(loc.getParent());
                    }
                } catch (Throwable ignored) {
                }

                List<Child> kids = new ArrayList<Child>();
                java.util.Collection<Location> children = null;
                try {
                    children = loc.getChildren();
                } catch (Throwable ignored) {
                }
                if (children != null) {
                    for (Location c : children) {
                        try {
                            Child ci = new Child();
                            ci.id = persistentId(c);
                            ci.name = displayName(c);
                            ci.hasTrend = hasTrend(c);
                            kids.add(ci);
                        } catch (Throwable ignored) {
                            // один проблемный узел не должен ломать весь уровень
                        }
                    }
                }
                Collections.sort(kids, new Comparator<Child>() {
                    @Override
                    public int compare(Child a, Child b) {
                        return safe(a.name).compareToIgnoreCase(safe(b.name));
                    }
                });
                boolean truncated = kids.size() > MAX_CHILDREN;
                if (truncated) {
                    kids = new ArrayList<Child>(kids.subList(0, MAX_CHILDREN));
                }

                StringBuilder sb = new StringBuilder(512);
                sb.append("{\"ok\":true,\"node\":{");
                sb.append("\"id\":").append(Json.q(persistentId(loc))).append(',');
                sb.append("\"name\":").append(Json.q(displayName(loc))).append(',');
                sb.append("\"path\":").append(Json.q(displayPath(loc))).append(',');
                sb.append("\"hasTrend\":").append(hasTrend(loc)).append(',');
                sb.append("\"trendSummary\":").append(directTrendSummary(loc));
                sb.append("},\"parentId\":").append(Json.q(parentId));
                sb.append(",\"children\":[");
                for (int i = 0; i < kids.size(); i++) {
                    if (i > 0) {
                        sb.append(',');
                    }
                    Child c = kids.get(i);
                    sb.append("{\"id\":").append(Json.q(safe(c.id)));
                    sb.append(",\"name\":").append(Json.q(safe(c.name)));
                    sb.append(",\"hasTrend\":").append(c.hasTrend);
                    sb.append('}');
                }
                sb.append("],\"childrenTruncated\":").append(truncated).append('}');
                return sb.toString();
            }
        });
    }

    /** Короткая подпись для тренда прямо на узле (или null). */
    private static String directTrendSummary(Location loc) {
        if (!hasTrend(loc)) {
            return "null";
        }
        try {
            TrendSource ts = loc.getAspect(TrendSource.class);
            return "{\"type\":" + Json.q(String.valueOf(ts == null ? "" : ts.getType()))
                    + ",\"samples\":" + samplesOf(loc) + "}";
        } catch (Exception e) {
            return "null";
        }
    }

    // ======================= тренды под узлом =======================

    /** Тренды под выбранным узлом (рекурсивно, с ограничением глубины и количества). */
    static String subtree(SystemConnection conn, final String nodeId, final int maxDepth, final int limit,
                          final String mask) throws Exception {
        return conn.runReadAction(new ReadActionResult<String>() {
            @Override
            public String execute(SystemAccess access) throws Exception {
                Tree geo = access.getTree(SystemTree.Geographic);
                Location start;
                if (nodeId == null || nodeId.trim().isEmpty()) {
                    start = geo.getRoot();
                } else {
                    try {
                        start = geo.resolve(nodeId.trim());
                    } catch (Exception e) {
                        return "{\"found\":0,\"error\":" + Json.q("узел не найден: " + nodeId) + ",\"items\":[]}";
                    }
                }
                return collect(geo, start, maxDepth, limit, mask);
            }
        });
    }

    /** Поиск тренда по имени и список трендов под найденной точкой (прежняя кнопка «Найти»). */
    static String list(SystemConnection conn, final String query, final int maxDepth, final int limit,
                       final String mask) throws Exception {
        return conn.runReadAction(new ReadActionResult<String>() {
            @Override
            public String execute(SystemAccess access) throws Exception {
                Tree geo = access.getTree(SystemTree.Geographic);
                Location start;
                if (query == null || query.trim().isEmpty()) {
                    start = geo.getRoot();
                } else {
                    start = search(geo, query.trim(), true);
                    if (start == null) {
                        return "{\"found\":0,\"error\":" + Json.q("не найдено: " + query) + ",\"items\":[]}";
                    }
                }
                return collect(geo, start, maxDepth, limit, mask);
            }
        });
    }

    /**
     * Тренды поддерева через штатный поиск аспектов WebCTRL:
     * start.find(TrendSource.class, acceptAll, FindDirection.DOWN) — рекурсивный обход
     * средствами самого API (без ручного getChildren()). Маска применяется к найденным,
     * лимит — после сортировки по полному пути.
     */
    private static String collect(Tree geo, Location start, int maxDepth, int limit, String mask) {
        int capped = Math.max(1, Math.min(limit, 500));
        List<Location> matched = new ArrayList<Location>();
        int totalTrends = 0;
        try {
            java.util.Collection<TrendSource> sources =
                    start.find(TrendSource.class, Acceptors.acceptAll(), FindDirection.DOWN);
            java.util.Set<String> seen = new java.util.HashSet<String>();
            if (hasTrend(start)) {
                String key = persistentId(start);
                if (key.isEmpty()) {
                    key = displayPath(start);
                }
                if (seen.add(key)) {
                    totalTrends++;
                    if (maskMatch(mask, start)) {
                        matched.add(start);
                    }
                }
            }
            for (TrendSource ts : sources) {
                try {
                    Location loc = ts.getLocation();
                    if (loc == null) {
                        continue;
                    }
                    String key = persistentId(loc);
                    if (key.isEmpty()) {
                        key = displayPath(loc);
                    }
                    if (!seen.add(key)) {
                        continue;
                    }
                    totalTrends++;
                    if (maskMatch(mask, loc)) {
                        matched.add(loc);
                    }
                } catch (Throwable ignored) {
                }
            }
        } catch (Throwable e) {
            // Резерв: ручной BFS, если штатный поиск почему-то недоступен.
            return collectBfs(geo, start, maxDepth, limit, mask);
        }

        Collections.sort(matched, new Comparator<Location>() {
            @Override
            public int compare(Location a, Location b) {
                return displayPath(a).compareToIgnoreCase(displayPath(b));
            }
        });
        boolean truncated = matched.size() > capped;
        if (truncated) {
            matched = new ArrayList<Location>(matched.subList(0, capped));
        }

        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"found\":").append(matched.size());
        sb.append(",\"truncated\":").append(truncated);
        sb.append(",\"visited\":").append(totalTrends);
        sb.append(",\"skipped\":0,\"resolveFailed\":0");
        sb.append(",\"items\":[");
        for (int i = 0; i < matched.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(toJson(matched.get(i)));
        }
        sb.append("]}");
        return sb.toString();
    }

    /** Резервный ручной обход поддерева (если Location.find не сработал). */
    private static String collectBfs(Tree geo, Location start, int maxDepth, int limit, String mask) {
        List<Location> found = new ArrayList<Location>();
        Deque<Node> queue = new ArrayDeque<Node>();
        queue.add(new Node(start, 0));
        Tree tree = geo != null ? geo : start.getTree();
        int visited = 0;
        int skipped = 0;
        int resolveFailed = 0;
        int capped = Math.max(1, Math.min(limit, 500));
        int depthCap = Math.max(0, Math.min(maxDepth, MAX_DEPTH));
        boolean truncated = false;

        while (!queue.isEmpty() && visited < MAX_VISITS) {
            Node node = queue.poll();
            visited++;
            if (hasTrend(node.loc) && maskMatch(mask, node.loc)) {
                if (found.size() >= capped) {
                    truncated = true;
                    break;
                }
                found.add(node.loc);
            }
            if (node.depth >= depthCap) {
                continue;
            }
            try {
                for (Location child : node.loc.getChildren()) {
                    Location ready = child;
                    try {
                        String cid = child.getPersistentLookupString(true);
                        if (cid != null && !cid.isEmpty() && tree != null) {
                            Location r = tree.resolve(cid);
                            if (r != null) {
                                ready = r;
                            } else {
                                resolveFailed++;
                            }
                        }
                    } catch (Exception ignored) {
                        resolveFailed++;
                    }
                    queue.add(new Node(ready, node.depth + 1));
                }
            } catch (Exception e) {
                skipped++;
            } catch (Throwable e) {
                skipped++;
            }
        }

        Collections.sort(found, new Comparator<Location>() {
            @Override
            public int compare(Location a, Location b) {
                return displayPath(a).compareToIgnoreCase(displayPath(b));
            }
        });

        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"found\":").append(found.size());
        sb.append(",\"truncated\":").append(truncated);
        sb.append(",\"visited\":").append(visited);
        sb.append(",\"skipped\":").append(skipped);
        sb.append(",\"resolveFailed\":").append(resolveFailed);
        sb.append(",\"items\":[");
        for (int i = 0; i < found.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(toJson(found.get(i)));
        }
        sb.append("]}");
        return sb.toString();
    }

    private static String toJson(Location loc) {
        StringBuilder sb = new StringBuilder(160);
        sb.append('{');
        sb.append("\"name\":").append(Json.q(displayName(loc))).append(',');
        sb.append("\"path\":").append(Json.q(displayPath(loc))).append(',');
        sb.append("\"id\":").append(Json.q(persistentId(loc))).append(',');
        sb.append("\"type\":").append(Json.q(typeOf(loc))).append(',');
        sb.append("\"samples\":").append(samplesOf(loc));
        sb.append('}');
        return sb.toString();
    }

    private static String typeOf(Location loc) {
        try {
            TrendSource ts = loc.getAspect(TrendSource.class);
            return ts == null ? "" : String.valueOf(ts.getType());
        } catch (Exception e) {
            return "";
        }
    }

    private static String samplesOf(Location loc) {
        try {
            TrendSource ts = loc.getAspect(TrendSource.class);
            return ts == null ? "null" : String.valueOf(ts.getNumberOfSamplesInDatabase());
        } catch (Exception e) {
            return "null";
        }
    }
}
