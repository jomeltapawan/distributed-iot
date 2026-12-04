"""
db.py - Database access for one house's NeonDB (PostgreSQL) database.

DataNiz writes every MQTT message into a table (e.g. "IoTDataCECS327_virtual")
with a JSON "payload" column that looks like:

    {
      "timestamp": "1764732000",
      "topic": "...",
      "parent_asset_uid": "...",
      "asset_uid": "...",                       <- identifies the board/device
      "board_name": "Arduino Board ... <id>",
      "ACS712 - Ammeter - Smart Refrigerator 1 <id>": "3.51",
      "Moisture Meter - Moisture Meter - Smart Refrigerator 1 <id>": "41.06",
      "DHT11 - Thermistor - Smart Refrigerator 1 <id>": "45.35"
    }

One DataSource object = one database. The server creates two: the LOCAL
database (this house) and the PEER database (the teammate's house).
Filtering by device and time happens inside PostgreSQL, so only the rows a
query needs are sent over the network.
"""

import json

import psycopg2
import psycopg2.extras

# Convert payload->>'timestamp' (epoch seconds, epoch ms or ISO text) to epoch seconds in SQL.
TS_SQL = """
CASE
  WHEN p->>'timestamp' ~ '^[0-9]+(\\.[0-9]+)?$' THEN
    CASE WHEN (p->>'timestamp')::numeric > 100000000000
         THEN (p->>'timestamp')::numeric / 1000
         ELSE (p->>'timestamp')::numeric END
  ELSE extract(epoch FROM (p->>'timestamp')::timestamptz)
END
"""


def _quote_ident(name):
    """Safely quote a table/column name (DataNiz table names contain capitals)."""
    return '"' + name.replace('"', '""') + '"'


class DataSource:
    def __init__(self, role, cfg):
        self.role = role                                  # "local" or "peer"
        self.house = cfg["house"]                          # e.g. "House A"
        self.owner = cfg.get("owner", self.house)          # student name
        self.url = cfg["db_url"]
        self.table = cfg.get("table", "IoTDataCECS327_virtual")
        self.payload_column = cfg.get("payload_column", "payload")
        self.metadata_table = cfg.get("metadata_table")    # optional
        self.timeout = int(cfg.get("connect_timeout_seconds", 10))

    # ---- connection ----

    def connect(self):
        return psycopg2.connect(self.url, connect_timeout=self.timeout)

    def _base_rows(self):
        """Sub-query exposing each row as p (jsonb), ts (epoch s) and uid."""
        return (
            f"(SELECT s.p, ({TS_SQL})::double precision AS ts, s.p->>'asset_uid' AS uid "
            f" FROM (SELECT {_quote_ident(self.payload_column)}::jsonb AS p "
            f"       FROM {_quote_ident(self.table)}) s "
            f" WHERE s.p ? 'asset_uid' AND s.p ? 'timestamp') r"
        )

    # ---- metadata / inventory ----

    def device_inventory(self):
        """One row per device stream: uid, parent uid, board name, first/last
        timestamp seen in THIS database, row count, and the latest payload
        (whose keys describe the device's sensors)."""
        sql = f"""
            SELECT DISTINCT ON (uid)
                   uid,
                   p->>'parent_asset_uid'                AS parent_uid,
                   p->>'board_name'                      AS board_name,
                   min(ts) OVER (PARTITION BY uid)       AS first_ts,
                   max(ts) OVER (PARTITION BY uid)       AS last_ts,
                   count(*) OVER (PARTITION BY uid)      AS n_rows,
                   p                                     AS sample_payload
            FROM {self._base_rows()}
            ORDER BY uid, ts DESC
        """
        with self.connect() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql)
            return [dict(r) for r in cur.fetchall()]

    def metadata_rows(self):
        """All rows of the DataNiz metadata table, as dicts (empty if not configured)."""
        if not self.metadata_table:
            return []
        sql = f"SELECT row_to_json(m) AS row FROM {_quote_ident(self.metadata_table)} m"
        try:
            with self.connect() as conn, conn.cursor() as cur:
                cur.execute(sql)
                return [r[0] for r in cur.fetchall()]
        except psycopg2.Error as e:
            print(f"[{self.house}] could not read metadata table {self.metadata_table}: {e}")
            return []

    # ---- readings ----

    def fetch_payloads(self, uids, start_ts, end_ts):
        """Return [(ts, uid, payload_dict)] for the given devices with start <= ts < end."""
        if not uids or end_ts <= start_ts:
            return []
        sql = f"""
            SELECT ts, uid, p
            FROM {self._base_rows()}
            WHERE uid = ANY(%s) AND ts >= %s AND ts < %s
            ORDER BY ts
        """
        with self.connect() as conn, conn.cursor() as cur:
            cur.execute(sql, (list(uids), start_ts, end_ts))
            rows = cur.fetchall()
        out = []
        for ts, uid, p in rows:
            if isinstance(p, str):
                p = json.loads(p)
            out.append((float(ts), uid, p))
        return out
