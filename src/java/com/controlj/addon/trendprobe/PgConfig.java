package com.controlj.addon.trendprobe;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

/**
 * Настройки подключения к PostgreSQL.
 * Хранятся в pg.properties рядом с selected-trends.txt.
 * Пароль хранится открыто — это тестовый стенд, не продакшен.
 */
final class PgConfig {

    static final class Config {
        String url = "jdbc:postgresql://localhost:5432/webctrl";
        String user = "webctrl";
        String password = "";
        /** Общее для всех трендов хранение в архиве, дней; 0 — хранить всё. */
        int retentionDays = 0;
    }

    private static final String FILE_NAME = "pg.properties";

    private PgConfig() {
    }

    static Config load(File dir) {
        Config c = new Config();
        File file = new File(dir, FILE_NAME);
        if (!file.isFile()) {
            return c;
        }
        Properties p = new Properties();
        try (Reader r = new InputStreamReader(new FileInputStream(file), StandardCharsets.UTF_8)) {
            p.load(r);
        } catch (IOException e) {
            System.err.println("[TrendExport] не удалось прочитать " + file + ": " + e.getMessage());
            return c;
        }
        c.url = p.getProperty("url", c.url);
        c.user = p.getProperty("user", c.user);
        c.password = p.getProperty("password", "");
        return c;
    }

    /** null в password означает «не менять сохранённый», null в retentionDays — не менять. */
    static void save(File dir, String url, String user, String password, Integer retentionDays) {
        Config old = load(dir);
        if (!dir.exists() && !dir.mkdirs()) {
            System.err.println("[TrendExport] не удалось создать " + dir);
            return;
        }
        Properties p = new Properties();
        p.setProperty("url", url == null ? old.url : url.trim());
        p.setProperty("user", user == null ? old.user : user.trim());
        if (password != null) {
            p.setProperty("password", password);
        } else {
            p.setProperty("password", old.password);
        }
        p.setProperty("retentionDays",
                Integer.toString(retentionDays == null ? old.retentionDays : Math.max(0, retentionDays)));
        File file = new File(dir, FILE_NAME);
        try (Writer w = new OutputStreamWriter(new FileOutputStream(file), StandardCharsets.UTF_8)) {
            p.store(w, "TrendExport PostgreSQL connection");
        } catch (IOException e) {
            System.err.println("[TrendExport] не удалось записать " + file + ": " + e.getMessage());
        }
    }
}
