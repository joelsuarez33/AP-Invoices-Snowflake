"""Tiempo de warehouse facturable por dia, reconstruido del historial de consultas.

ACCOUNT_USAGE necesita ACCOUNTADMIN. Este script usa en cambio la funcion
INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER con el usuario del pipeline, que
siempre puede ver sus propias consultas (ultimos 7 dias).

Como factura Snowflake un warehouse: desde que se enciende hasta que se apaga,
con un minimo de 60 segundos por encendido. Se apaga AUTO_SUSPEND segundos
despues de la ultima consulta. Entonces:

- dos consultas separadas por menos de AUTO_SUSPEND caen en el mismo
  encendido;
- cada encendido cuesta max(60, ultima_fin - primer_inicio + AUTO_SUSPEND).

Es una estimacion por arriba: Snowflake revisa la suspension cada tantos
segundos, y el apagado real puede llegar un poco despues. La cifra exacta en
creditos esta en sql/04_cost_audit.sql (bloque 2), con ACCOUNTADMIN.

Uso
---
    python scripts/measure_warehouse.py                  # ultimos 7 dias
    python scripts/measure_warehouse.py --json out.json  # ademas, el detalle
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config
import load

AR_TZ = dt.timezone(dt.timedelta(hours=-3))
MEASURE_TAG = "measure_warehouse"

QUERY = """
select start_time, end_time, query_tag, query_type, warehouse_name
from table({database}.information_schema.query_history_by_user(
    user_name => current_user(),
    end_time_range_start => dateadd(hour, -167, current_timestamp()),
    result_limit => 10000))
where warehouse_name is not null
  and execution_status = 'SUCCESS'
  and coalesce(query_tag, '') <> %(tag)s
  -- El ALTER SESSION que pone el tag corre todavia sin tag: tambien es de
  -- este script, y no tiene que contar como un encendido del pipeline.
  and not startswith(lower(query_text), 'alter session set query_tag = ''' || %(tag)s)
order by start_time
"""


def sessions(queries: list[tuple], suspend: int) -> list[dict]:
    """Agrupa consultas en encendidos del warehouse."""
    out: list[dict] = []
    for start, end, tag, _qtype, wh in queries:
        current = out[-1] if out else None
        if current and current["wh"] == wh and (start - current["end"]).total_seconds() <= suspend:
            current["end"] = max(current["end"], end)
            current["queries"] += 1
            current["tags"].add(tag or "sin tag")
        else:
            out.append({"wh": wh, "start": start, "end": end, "queries": 1, "tags": {tag or "sin tag"}})
    for s in out:
        s["billed"] = max(60.0, (s["end"] - s["start"]).total_seconds() + suspend)
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--json", type=Path, help="escribe el detalle por encendido")
    args = parser.parse_args(argv)

    warehouse = config.require_env("SNOWFLAKE_WAREHOUSE")
    database = config.snowflake_objects()["database"]
    connection = load.connect()
    try:
        cur = connection.cursor()
        cur.execute(f"alter session set query_tag = '{MEASURE_TAG}'")
        cur.execute(f"show warehouses like '{warehouse}'")
        cols = [c[0] for c in cur.description]
        row = dict(zip(cols, cur.fetchone(), strict=True))
        suspend = int(row["auto_suspend"])
        cur.execute(QUERY.format(database=database), {"tag": MEASURE_TAG})
        queries = cur.fetchall()
    finally:
        connection.close()

    found = sessions(queries, suspend)
    print(f"{warehouse}: AUTO_SUSPEND = {suspend} s, size = {row['size']}")
    print(f"{len(queries)} consultas, {len(found)} encendidos en 7 dias\n")
    print(f"{'inicio (AR)':<17} {'consultas':>9} {'activo s':>9} {'facturado s':>11}  tags")
    by_day: dict[str, list[float]] = {}
    for s in found:
        start = s["start"].astimezone(AR_TZ)
        active = (s["end"] - s["start"]).total_seconds()
        by_day.setdefault(start.strftime("%Y-%m-%d"), []).append(s["billed"])
        print(f"{start:%Y-%m-%d %H:%M}  {s['queries']:>9} {active:>9.0f} {s['billed']:>11.0f}  "
              + ", ".join(sorted(s["tags"])))
    print(f"\n{'dia':<11} {'encendidos':>10} {'facturado s':>11}")
    for day, billed in sorted(by_day.items()):
        print(f"{day:<11} {len(billed):>10} {sum(billed):>11.0f}")

    if args.json:
        args.json.write_text(json.dumps([
            {"start": s["start"].isoformat(), "end": s["end"].isoformat(), "queries": s["queries"],
             "billed": s["billed"], "tags": sorted(s["tags"])} for s in found
        ], indent=1), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
