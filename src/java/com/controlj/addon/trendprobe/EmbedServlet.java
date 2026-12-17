package com.controlj.addon.trendprobe;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.PrintWriter;

/**
 * Контент для графического элемента WebCTRL «Add-on Content».
 *
 * В WebCTRL указывается: Add-on Name = TrendExport (из System Settings → Add-ons → Path без /),
 * Content Path = include_content. Элемент грузит этот URL в свой бокс; мы отдаём минимальную
 * страницу с iframe на основной интерфейс в режиме встраивания (?embed=1), чтобы содержимое
 * растягивалось на весь бокс и не зависело от его размера.
 */
public class EmbedServlet extends HttpServlet {

    private static final long serialVersionUID = 1L;

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws ServletException, IOException {
        resp.setContentType("text/html; charset=UTF-8");
        resp.setHeader("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0");
        resp.setHeader("Pragma", "no-cache");
        resp.setHeader("Expires", "0");

        String ctx = req.getContextPath();
        if (ctx == null) {
            ctx = "";
        }
        String src = ctx + "/page?embed=1";

        PrintWriter w = resp.getWriter();
        w.write("<!DOCTYPE html>\n");
        w.write("<html lang=\"ru\"><head><meta charset=\"utf-8\">\n");
        w.write("<meta http-equiv=\"Cache-Control\" content=\"no-cache, no-store, must-revalidate\">\n");
        w.write("<style>html,body{margin:0;padding:0;height:100%;background:#000;overflow:hidden}"
                + "iframe{display:block;width:100%;height:100%;border:0;background:#000}</style>\n");
        w.write("</head><body>\n");
        w.write("<iframe src=\"" + src + "\" allowfullscreen></iframe>\n");
        w.write("</body></html>\n");
        w.flush();
    }
}
