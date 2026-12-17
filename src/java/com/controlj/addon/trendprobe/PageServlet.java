package com.controlj.addon.trendprobe;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Отдаёт страницу аддона с запретом кэширования.
 *
 * Статический index.html браузер уверенно кэширует, и после обновления аддона можно долго
 * видеть старую страницу (как раз это и случилось: сервлет новый, а страница старая).
 * Поэтому HTML читается из /app.html и отдаётся с Cache-Control: no-store.
 */
public class PageServlet extends HttpServlet {

    private static final long serialVersionUID = 1L;

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws ServletException, IOException {
        String ver = readText("/version.txt");
        resp.setContentType("text/html; charset=UTF-8");
        resp.setHeader("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0");
        resp.setHeader("Pragma", "no-cache");
        resp.setHeader("Expires", "0");
        if (ver != null && !ver.isEmpty()) {
            resp.setHeader("X-TrendExport-Version", ver);
        }

        InputStream src = getServletContext().getResourceAsStream("/app.html");
        if (src == null) {
            resp.sendError(HttpServletResponse.SC_NOT_FOUND, "app.html");
            return;
        }
        try (InputStream in = src) {
            OutputStream out = resp.getOutputStream();
            byte[] buf = new byte[1 << 14];
            int n;
            while ((n = in.read(buf)) > 0) {
                out.write(buf, 0, n);
            }
            out.flush();
        }
    }

    private String readText(String path) {
        try (InputStream in = getServletContext().getResourceAsStream(path)) {
            if (in == null) {
                return null;
            }
            ByteArrayOutputStream b = new ByteArrayOutputStream();
            byte[] buf = new byte[1024];
            int n;
            while ((n = in.read(buf)) > 0) {
                b.write(buf, 0, n);
            }
            return new String(b.toByteArray(), StandardCharsets.UTF_8).trim();
        } catch (IOException e) {
            return null;
        }
    }
}
