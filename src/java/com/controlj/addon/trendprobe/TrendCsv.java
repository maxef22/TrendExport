package com.controlj.addon.trendprobe;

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
import com.controlj.green.addonsupport.access.trend.TrendDigitalSample;
import com.controlj.green.addonsupport.access.trend.TrendEquipmentColorSample;
import com.controlj.green.addonsupport.access.trend.TrendProcessor;
import com.controlj.green.addonsupport.access.trend.TrendRange;
import com.controlj.green.addonsupport.access.trend.TrendRangeFactory;

import java.time.Instant;
import java.util.Date;
import java.util.Locale;

/**
 * Чтение окна тренда из WebCTRL в CSV-строки (без заголовка).
 * Время: iso (по умолчанию), epoch или оба — задаётся параметром time.
 *
 * Ничего не накапливает между окнами: вызывающий код решает, куда отдать строки.
 */
final class TrendCsv {

    static String normalize(String raw) {
        String m = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
        if ("iso".equals(m) || "both".equals(m)) {
            return m;
        }
        return "epoch";
    }

    static String header(String timeMode) {
        String m = normalize(timeMode);
        if ("epoch".equals(m)) {
            return "\uFEFFts_epoch_ms;value\n";
        }
        if ("both".equals(m)) {
            return "\uFEFFts_iso_utc;ts_epoch_ms;value\n";
        }
        return "\uFEFFts_iso_utc;value\n";
    }

    private TrendCsv() {
    }

    /** Фильтр аналоговых значений при выгрузке CSV. mode: all | out (вне диапазона) | in (внутри). */
    static final class ValueFilter {
        String mode = "all";
        Double vmin;
        Double vmax;

        boolean active() {
            return !"all".equals(mode) && (vmin != null || vmax != null);
        }

        boolean passes(double v) {
            if (!active()) {
                return true;
            }
            if (Double.isNaN(v)) {
                return false;
            }
            if ("out".equals(mode)) {
                boolean below = vmin != null && v < vmin;
                boolean above = vmax != null && v > vmax;
                return below || above;
            }
            if ("in".equals(mode)) {
                if (vmin != null && v < vmin) {
                    return false;
                }
                if (vmax != null && v > vmax) {
                    return false;
                }
                return true;
            }
            return true;
        }
    }

    private static void row(StringBuilder sb, long ts, String value, String timeMode) {
        if ("epoch".equals(timeMode)) {
            sb.append(ts);
        } else if ("both".equals(timeMode)) {
            sb.append(Instant.ofEpochMilli(ts)).append(';').append(ts);
        } else {
            sb.append(Instant.ofEpochMilli(ts));
        }
        sb.append(';').append(value).append('\n');
    }

    /** Границы истории тренда: [0] = самый старый сэмпл, [1] = самый свежий (мс), 0 = нет данных. */
    static long[] bounds(SystemConnection conn, final String lookup) throws Exception {
        final long[] t = {0, 0};
        conn.runReadAction(FieldAccessFactory.newDisabledFieldAccess(), new ReadAction() {
            @Override
            public void execute(SystemAccess access) throws Exception {
                Tree geo = access.getTree(SystemTree.Geographic);
                Location loc = TrendFinder.resolve(geo, lookup);
                TrendSource ts = loc.getAspect(TrendSource.class);
                if (ts == null) {
                    throw new IllegalStateException("нет TrendSource: " + lookup);
                }
                Date o = ts.getOldestSampleTimeInDatabase();
                Date l = ts.getLatestSampleTimeInDatabase();
                if (o != null) {
                    t[0] = o.getTime();
                }
                if (l != null) {
                    t[1] = l.getTime();
                }
            }
        });
        return t;
    }

    static String readWindow(SystemConnection conn, final String lookup, final long fromMs, final long toMs,
                             String timeMode, final ValueFilter filter) throws Exception {
        final String mode = normalize(timeMode);
        final StringBuilder sb = new StringBuilder(1 << 16);
        conn.runReadAction(new ReadAction() {
            @Override
            public void execute(SystemAccess access) throws Exception {
                Tree geo = access.getTree(SystemTree.Geographic);
                Location loc = TrendFinder.resolve(geo, lookup);
                TrendSource ts = loc.getAspect(TrendSource.class);
                if (ts == null) {
                    throw new IllegalStateException("нет TrendSource: " + lookup);
                }
                TrendRange range = TrendRangeFactory.byDateRange(new Date(fromMs), new Date(toMs));
                switch (ts.getType()) {
                    case Analog:
                        ((AnalogTrendSource) ts).getTrendData(range).process(new TrendProcessor<TrendAnalogSample>() {
                            @Override
                            public void processStart(Date d, TrendAnalogSample s) {
                            }

                            @Override
                            public void processData(TrendAnalogSample s) {
                                double v = s.doubleValue();
                                if (filter != null && !filter.passes(v)) {
                                    return;
                                }
                                row(sb, s.getTimeInMillis(), Double.isNaN(v) ? "" : Double.toString(v), mode);
                            }

                            @Override
                            public void processEnd(Date d, TrendAnalogSample s) {
                            }

                            @Override
                            public void processHole(Date a, Date b) {
                            }
                        });
                        break;
                    case Digital:
                        ((DigitalTrendSource) ts).getTrendData(range).process(new TrendProcessor<TrendDigitalSample>() {
                            @Override
                            public void processStart(Date d, TrendDigitalSample s) {
                            }

                            @Override
                            public void processData(TrendDigitalSample s) {
                                row(sb, s.getTimeInMillis(), s.getState() ? "1" : "0", mode);
                            }

                            @Override
                            public void processEnd(Date d, TrendDigitalSample s) {
                            }

                            @Override
                            public void processHole(Date a, Date b) {
                            }
                        });
                        break;
                    case EquipmentColor:
                        ((EquipmentColorTrendSource) ts).getTrendData(range)
                                .process(new TrendProcessor<TrendEquipmentColorSample>() {
                            @Override
                            public void processStart(Date d, TrendEquipmentColorSample s) {
                            }

                            @Override
                            public void processData(TrendEquipmentColorSample s) {
                                String v = "";
                                try {
                                    if (s.value() != null && s.value().getColor() != null) {
                                        v = Integer.toString(s.value().getColor().getRGB());
                                    }
                                } catch (Exception ignored) {
                                }
                                row(sb, s.getTimeInMillis(), v, mode);
                            }

                            @Override
                            public void processEnd(Date d, TrendEquipmentColorSample s) {
                            }

                            @Override
                            public void processHole(Date a, Date b) {
                            }
                        });
                        break;
                    default:
                        throw new IllegalStateException("тип тренда не поддержан: " + ts.getType());
                }
            }
        });
        return sb.toString();
    }
}
