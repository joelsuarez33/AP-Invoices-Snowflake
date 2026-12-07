"""Genera index.html (ingles, la pagina por defecto) y es.html (espanol) desde template.html.

Los textos de cada idioma estan aca; el diseno y el codigo, una sola vez en la
plantilla. Uso: python docs/evidencia/build.py
"""

import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = "https://github.com/joelsuarez33/AP-Invoices-Snowflake"
ADR = f"{REPO}/blob/main/docs/DECISIONS.md"
NO_ACCENTS = str.maketrans("áéíóúÁÉÍÓÚ", "aeiouAEIOU")

ES = {
    "lang": "es",
    "title": "Evidencia pipeline español",
    "other_url": "index.html",
    "other_label": "English",
    "h1": "51 corridas en verde, ningún error de dbt en 12 semanas y 45 % menos de warehouse",
    "lede": (
        "Pipeline ELT incremental de partidas de acreedores SAP (FBL1N) sobre Snowflake + dbt, "
        "orquestado primero con scripts y después con Dagster. Todo lo de esta página sale de la "
        f'historia pública de GitHub Actions del repo <a href="{REPO}">joelsuarez33/AP-Invoices-Snowflake</a>.'
    ),
    "cal_h": "Una luz por día: tres etapas, una caída y su arreglo",
    "key_old": "Exitosa, scripts (pipeline.yml)",
    "key_dg": "Exitosa, Dagster (dagster_daily.yml)",
    "key_fail": "Fallida",
    "key_none": "Sin corrida",
    "era1": "<b>13 sep - 7 oct · scripts.</b> Workflow con cinco scripts en secuencia: generar, normalizar, cargar, dbt, exportar. 20 corridas exitosas.",
    "era2": "<b>8 oct - 3 nov · caída.</b> Terminó el trial de Snowflake y la API del BCRA pasó a responder 403. El pipeline cortó antes de cargar datos a medias.",
    "era3": "<b>3 nov - 5 dic · Dagster.</b> Un backfill de 27 días en una sola corrida puso al día el ledger; después, una corrida por día. El 04/12 faltó la cotización de un día; el arreglo se validó con la corrida optimizada del 05/12.",
    "opt_h": "Caso de optimización: un solo encendido del warehouse por día",
    "opt_p": (
        "Snowflake factura cada encendido del warehouse con un mínimo de 60 s, más los 60 s de "
        "<code>AUTO_SUSPEND</code> después de la última consulta. Medido, cada día había dos encendidos: "
        "la corrida diaria y el <code>dbt docs generate</code> del workflow de Pages, que hacía 19 s de "
        "trabajo y pagaba 78 s. Medido antes, cambiado, medido después: "
        f'<a href="{ADR}">ADR-017</a>.'
    ),
    "opt_steps": (
        "<div><b>1. Medir.</b> <code>scripts/measure_warehouse.py</code> reconstruye los encendidos desde "
        "<code>QUERY_HISTORY_BY_USER</code>, sin ACCOUNTADMIN.</div>"
        "<div><b>2. Un encendido.</b> Docs de dbt y export del tablero dentro del job diario; Pages los toma "
        "de la rama <code>artifacts</code> y ya no se conecta a Snowflake.</div>"
        "<div><b>3. Lunes a viernes.</b> Cron <code>0 9 * * 1-5</code>; el lunes procesa viernes, sábado y "
        "domingo en una corrida (<code>BackfillPolicy.single_run</code>).</div>"
        "<div><b>4. Medir de nuevo.</b> Corrida del 05/12: 1 encendido, 316 consultas, 180 s facturados, "
        "dos particiones, 161/161 nodos en PASS.</div>"
    ),
    "opt_bars_h": "Segundos facturados por día",
    "opt_k_pipe": "Corrida diaria",
    "opt_k_pages": "Encendido de Pages (docs de dbt)",
    "opt_bars_note": "* Corrida manual con el cambio: procesó dos particiones (03/12 y 04/12) e incluyó docs y export, y aun así facturó menos que un día normal de antes.",
    "opt_tab_h": "Antes y después",
    "opt_before": "Antes",
    "opt_after": "Después",
    "opt_delta": "Cambio",
    "opt_rows": (
        "<tr><td>Encendidos por corrida</td><td class=r>2</td><td class=r>1</td><td class=r>-1</td></tr>"
        "<tr><td>Segundos facturados por corrida</td><td class=r>~238</td><td class=r>180</td><td class=r>-24 %</td></tr>"
        "<tr><td>Corridas por mes</td><td class=r>30</td><td class=r>22</td><td class=r>-8</td></tr>"
        "<tr><td>Minutos de warehouse por mes</td><td class=r>~119</td><td class=r>~66</td><td class=r><b>-45 %</b></td></tr>"
        "<tr><td>Créditos XSMALL por mes</td><td class=r>2,0</td><td class=r>1,1</td><td class=r>-45 %</td></tr>"
        "<tr><td>Workflows con la clave de Snowflake</td><td class=r>2</td><td class=r>1</td><td class=r>-1</td></tr>"
    ),
    "opt_tab_note": (
        "Antes: <code>measure_warehouse.py</code> sobre el 30/11, 02/12 y 03/12. Después: la corrida "
        f'<a href="{REPO}/actions/runs/47563324291">47563324291</a>. Por mes = segundos por corrida &times; corridas '
        "del calendario; la cifra exacta en créditos sale de <code>sql/04_cost_audit.sql</code>."
    ),
    "opt_fig_alt": "Pasos de la corrida optimizada en GitHub Actions",
    "opt_fig": "<b>La corrida optimizada.</b> <code>dbt docs generate</code> y el export corren justo después del job de Dagster, con el warehouse todavía encendido.",
    "next_h": "La próxima palanca: los tests",
    "next_p": "En <code>dbt build</code> los 146 tests son el 81 % del tiempo de consultas. Correr diario solo los críticos (reconciliación contra RAW, clave única, relationships) y la suite completa una vez por semana, y sacar del build diario los seeds estáticos y <code>dim_date</code>.",
    "next_note": "Suma de execution_time por tipo de nodo en una corrida; con 8 threads el reloj marca 67 s. Medido, todavía sin aplicar.",
    "fig_dg_alt": "Grafo de linaje de Dagster desde la ingesta hasta fct_ap_open_items",
    "fig_dg": "<b>Dagster: assets, no tareas.</b> La ingesta son dos assets particionados por día (<code>fbl1n_extract</code>, <code>raw_fbl1n_change_feed</code>); cada modelo de dbt es un asset y sus tests son checks.",
    "fig_dbt_alt": "Grafo de linaje de dbt docs",
    "fig_dbt": "<b>dbt: staging, intermediate, marts.</b> Linaje publicado en GitHub Pages, de la source RAW al exposure del tablero, con los cuatro tests propios.",
    "shots_h": "Capturas de las corridas",
    "shots_p": "Páginas públicas de GitHub Actions y del tablero, capturadas el 2026-12-05. Los logs completos de cada corrida se ven con una sesión de GitHub.",
    "tab_h": "Las 51 corridas exitosas, una por una",
    "tab_p": "Cada fila enlaza a su corrida en GitHub. Particiones: los días de extracto que procesó la corrida. dbt: nodos en PASS sobre el total de <code>dbt build</code> (modelos, seeds, snapshot y tests).",
    "f_label": "Filtrar por etapa",
    "f_all": "Todas",
    "f_scripts": "Scripts",
    "th_date": "Fecha (AR)",
    "th_stage": "Etapa",
    "th_trigger": "Disparo",
    "th_parts": "Particiones",
    "th_days": "Días",
    "th_dur": "Duración",
    "js": {
        "md": False,
        "f_runs": "corridas exitosas, del {a} al {b}",
        "f_clean": "con dbt build sin errores",
        "f_back": "procesados en un solo backfill ({t})",
        "f_med": "duración mediana con Dagster",
        "f_opt": "minutos de warehouse por mes, medido antes y después",
        "days": "días",
        "months": ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"],
        "wd": ["lun", "", "mié", "", "vie", "", "dom"],
        "to": "a",
        "scripts": "scripts",
        "optimized": "optimizada",
        "ev": {"cron": "programada", "manual": "manual", "push": "push"},
        "resume": "encendido",
        "resumes": "encendidos",
        "n_tests": "Tests (146)",
        "n_models": "Modelos (11)",
        "n_seeds": "Seeds (3)",
        "n_snap": "Snapshot (1)",
        "err": "No se pudo cargar runs.json.",
        "shots": [
            ["01_runs_dagster", "Las corridas exitosas de Dagster", "listado filtrado por éxito, con la duración de cada una (2 a 3 minutos)."],
            ["03_backfill_steps", "El backfill de 27 días, paso a paso", "una sola corrida manual con full_refresh puso al día del 07/10 al 02/11."],
            ["05_daily_steps", "Una corrida diaria típica", "la clave privada se escribe a un archivo temporal y se borra al final."],
            ["02_backfill_summary", "Resumen del backfill", "annotations: el aviso de cotizaciones que no frena la corrida."],
            ["06_old_pipeline_run", "La etapa de scripts", "generate, normalize, load, dbt y export en un job, en menos de 2 minutos."],
            ["07_pr_checks", "El PR de la migración a Dagster", "CI con gitleaks, ruff, sqlfluff, dbt parse, dagster validate y pytest."],
            ["08_tablero", "El resultado: tablero de cuentas a pagar", "sitio estático en GitHub Pages; nunca consulta Snowflake."],
            ["04_daily_summary", "Resumen de una corrida diaria", "estado, duración y anotaciones de la corrida del 03/12."],
        ],
    },
}

EN = {
    "lang": "en",
    "title": "Pipeline evidence",
    "other_url": "es.html",
    "other_label": "Español",
    "h1": "51 green runs, zero dbt errors in 12 weeks, and 45 % less warehouse time",
    "lede": (
        "Incremental ELT pipeline for SAP vendor line items (FBL1N) on Snowflake + dbt, orchestrated "
        "first with scripts and then with Dagster. Everything on this page comes from the public GitHub "
        f'Actions history of <a href="{REPO}">joelsuarez33/AP-Invoices-Snowflake</a>.'
    ),
    "cal_h": "One light per day: three stages, one outage and its fix",
    "key_old": "Succeeded, scripts (pipeline.yml)",
    "key_dg": "Succeeded, Dagster (dagster_daily.yml)",
    "key_fail": "Failed",
    "key_none": "No run",
    "era1": "<b>Sep 13 - Oct 7 · scripts.</b> A workflow running five scripts in sequence: generate, normalize, load, dbt, export. 20 successful runs.",
    "era2": "<b>Oct 8 - Nov 3 · outage.</b> The Snowflake trial ended and the BCRA API started returning 403. The pipeline stopped before loading partial data.",
    "era3": "<b>Nov 3 - Dec 5 · Dagster.</b> A 27-day backfill in a single run brought the ledger up to date; after that, one run per day. On Dec 4 one day's FX rate was missing; the fix was validated by the optimized run on Dec 5.",
    "opt_h": "Optimization case: one warehouse resume per day",
    "opt_p": (
        "Snowflake bills every warehouse resume for at least 60 s, plus the 60 s of "
        "<code>AUTO_SUSPEND</code> after the last query. Measured, every day had two resumes: the daily "
        "run and the <code>dbt docs generate</code> in the Pages workflow, which did 19 s of work and paid "
        f'for 78 s. Measured before, changed, measured after: <a href="{ADR}">ADR-017</a>.'
    ),
    "opt_steps": (
        "<div><b>1. Measure.</b> <code>scripts/measure_warehouse.py</code> rebuilds the resumes from "
        "<code>QUERY_HISTORY_BY_USER</code>, without ACCOUNTADMIN.</div>"
        "<div><b>2. One resume.</b> dbt docs and the dashboard export run inside the daily job; Pages takes "
        "them from the <code>artifacts</code> branch and no longer connects to Snowflake.</div>"
        "<div><b>3. Weekdays only.</b> Cron <code>0 9 * * 1-5</code>; Monday processes Friday, Saturday and "
        "Sunday in one run (<code>BackfillPolicy.single_run</code>).</div>"
        "<div><b>4. Measure again.</b> Dec 5 run: 1 resume, 316 queries, 180 s billed, two partitions, "
        "161/161 nodes passing.</div>"
    ),
    "opt_bars_h": "Billed seconds per day",
    "opt_k_pipe": "Daily run",
    "opt_k_pages": "Pages resume (dbt docs)",
    "opt_bars_note": "* Manual run with the change: it processed two partitions (Dec 3 and Dec 4) and included docs and export, and still billed less than a normal day before.",
    "opt_tab_h": "Before and after",
    "opt_before": "Before",
    "opt_after": "After",
    "opt_delta": "Change",
    "opt_rows": (
        "<tr><td>Resumes per run</td><td class=r>2</td><td class=r>1</td><td class=r>-1</td></tr>"
        "<tr><td>Billed seconds per run</td><td class=r>~238</td><td class=r>180</td><td class=r>-24 %</td></tr>"
        "<tr><td>Runs per month</td><td class=r>30</td><td class=r>22</td><td class=r>-8</td></tr>"
        "<tr><td>Warehouse minutes per month</td><td class=r>~119</td><td class=r>~66</td><td class=r><b>-45 %</b></td></tr>"
        "<tr><td>XSMALL credits per month</td><td class=r>2.0</td><td class=r>1.1</td><td class=r>-45 %</td></tr>"
        "<tr><td>Workflows holding the Snowflake key</td><td class=r>2</td><td class=r>1</td><td class=r>-1</td></tr>"
    ),
    "opt_tab_note": (
        "Before: <code>measure_warehouse.py</code> over Nov 30, Dec 2 and Dec 3. After: run "
        f'<a href="{REPO}/actions/runs/47563324291">47563324291</a>. Per month = seconds per run &times; runs '
        "in the calendar; the exact credit figure comes from <code>sql/04_cost_audit.sql</code>."
    ),
    "opt_fig_alt": "Steps of the optimized run in GitHub Actions",
    "opt_fig": "<b>The optimized run.</b> <code>dbt docs generate</code> and the export run right after the Dagster job, while the warehouse is still up.",
    "next_h": "The next lever: tests",
    "next_p": "In <code>dbt build</code> the 146 tests are 81 % of query time. Run only the critical ones daily (reconciliation against RAW, unique key, relationships) and the full suite weekly, and drop the static seeds and <code>dim_date</code> from the daily build.",
    "next_note": "Sum of execution_time by node type in one run; with 8 threads the wall clock reads 67 s. Measured, not yet applied.",
    "fig_dg_alt": "Dagster lineage graph from ingestion to fct_ap_open_items",
    "fig_dg": "<b>Dagster: assets, not tasks.</b> Ingestion is two daily-partitioned assets (<code>fbl1n_extract</code>, <code>raw_fbl1n_change_feed</code>); every dbt model is an asset and its tests are checks.",
    "fig_dbt_alt": "dbt docs lineage graph",
    "fig_dbt": "<b>dbt: staging, intermediate, marts.</b> Lineage published on GitHub Pages, from the RAW source to the dashboard exposure, with the four custom tests.",
    "shots_h": "Screenshots of the runs",
    "shots_p": "Public GitHub Actions and dashboard pages, captured on 2026-12-05. Full logs of each run are visible with a GitHub session.",
    "tab_h": "All 51 successful runs, one by one",
    "tab_p": "Each row links to its GitHub run. Partitions: the extract days the run processed. dbt: passing nodes over the <code>dbt build</code> total (models, seeds, snapshot and tests).",
    "f_label": "Filter by stage",
    "f_all": "All",
    "f_scripts": "Scripts",
    "th_date": "Date (AR)",
    "th_stage": "Stage",
    "th_trigger": "Trigger",
    "th_parts": "Partitions",
    "th_days": "Days",
    "th_dur": "Duration",
    "js": {
        "md": True,
        "f_runs": "successful runs, {a} to {b}",
        "f_clean": "with dbt build error-free",
        "f_back": "processed in a single backfill ({t})",
        "f_med": "median duration with Dagster",
        "f_opt": "warehouse minutes per month, measured before and after",
        "days": "days",
        "months": ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"],
        "wd": ["Mon", "", "Wed", "", "Fri", "", "Sun"],
        "to": "to",
        "scripts": "scripts",
        "optimized": "optimized",
        "ev": {"cron": "scheduled", "manual": "manual", "push": "push"},
        "resume": "resume",
        "resumes": "resumes",
        "n_tests": "Tests (146)",
        "n_models": "Models (11)",
        "n_seeds": "Seeds (3)",
        "n_snap": "Snapshot (1)",
        "err": "Could not load runs.json.",
        "shots": [
            ["01_runs_dagster", "The successful Dagster runs", "list filtered by success, with each run's duration (2 to 3 minutes)."],
            ["03_backfill_steps", "The 27-day backfill, step by step", "one manual full_refresh run caught up Oct 7 to Nov 2."],
            ["05_daily_steps", "A typical daily run", "the private key is written to a temp file and deleted at the end."],
            ["02_backfill_summary", "Backfill summary", "annotations: the FX-rate warning that does not stop the run."],
            ["06_old_pipeline_run", "The scripts stage", "generate, normalize, load, dbt and export in one job, in under 2 minutes."],
            ["07_pr_checks", "The Dagster migration PR", "CI with gitleaks, ruff, sqlfluff, dbt parse, dagster validate and pytest."],
            ["08_tablero", "The result: accounts payable dashboard", "static site on GitHub Pages; it never queries Snowflake."],
            ["04_daily_summary", "Summary of a daily run", "status, duration and annotations of the Dec 3 run."],
        ],
    },
}


def render(texts: dict) -> str:
    html = (HERE / "template.html").read_text(encoding="utf-8")
    for key, value in texts.items():
        if key != "js":
            # Estilo del repo: sin tildes. El titulo queda como lo pidio el usuario.
            html = html.replace(f"«{key}»", value if key == "title" else value.translate(NO_ACCENTS))
    js = json.dumps(texts["js"], ensure_ascii=False).translate(NO_ACCENTS)
    html = html.replace("«js_text»", js)
    assert "«" not in html, html[html.index("«"):][:40]
    return html


if __name__ == "__main__":
    (HERE / "index.html").write_text(render(EN), encoding="utf-8")
    (HERE / "es.html").write_text(render(ES), encoding="utf-8")
    print("index.html (en), es.html (es)")
