"""
inspect_db.py - Check both databases and show what the server will see.

Run this BEFORE the server (and in your demo) to show:
  * that both NeonDB databases are reachable,
  * the DataNiz tables in each database and their columns,
  * every device stream found, with first/last timestamp (Pacific) per DB,
  * which house owns each device and when sharing (replication) began.

Run:  python inspect_db.py            (uses config.json)
"""

import json
import sys
from pathlib import Path

from db import DataSource
from metadata import DeviceRegistry
from units import fmt_pacific


def list_tables(src):
    sql = """SELECT table_name, column_name, data_type
             FROM information_schema.columns
             WHERE table_schema = 'public'
             ORDER BY table_name, ordinal_position"""
    with src.connect() as conn, conn.cursor() as cur:
        cur.execute(sql)
        tables = {}
        for table, col, dtype in cur.fetchall():
            tables.setdefault(table, []).append(f"{col} ({dtype})")
        return tables


def main():
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("config.json")
    config = json.loads(path.read_text(encoding="utf-8"))
    sources = {"local": DataSource("local", config["local"]), "peer": DataSource("peer", config["peer"])}

    for role, src in sources.items():
        print(f"\n=== {src.house} ({src.owner}) - {role} database ===")
        try:
            for table, cols in list_tables(src).items():
                print(f"  table {table}: {', '.join(cols)}")
            meta = src.metadata_rows()
            print(f"  metadata table rows: {len(meta)}")
            for row in meta[:3]:
                print("   ", json.dumps(row, default=str)[:400])
        except Exception as e:
            print(f"  ERROR: cannot read this database: {e}")

    registry = DeviceRegistry(sources, config).build()
    print("\n=== Device registry (built from DataNiz metadata) ===")
    for dev in sorted(registry.devices.values(), key=lambda d: (d.house, d.name)):
        print(f"\n  {dev.describe()}")
        print(f"    full uid: {dev.uid}   board: {dev.board_name}")
        print(f"    sensors : " + ", ".join(f"{k} <- '{v}'" for k, v in dev.sensors.items()))
        for role in ("local", "peer"):
            if role in dev.first_seen:
                print(f"    in {sources[role].house} DB: {dev.rows[role]} rows, "
                      f"{fmt_pacific(dev.first_seen[role])} -> {fmt_pacific(dev.last_seen[role])}")
        if dev.replicated_from:
            print(f"    replicated into local DB since {fmt_pacific(dev.replicated_from)} "
                  f"(earlier data exists only in {dev.house}'s DB)")
        if dev.metadata:
            print(f"    metadata rows matched: {len(dev.metadata)}")

    start = registry.sharing_start()
    print("\nSharing into local DB began:", fmt_pacific(start) if start else "no shared data found yet")
    if registry.errors:
        print("Unreachable databases:", registry.errors)


if __name__ == "__main__":
    main()
