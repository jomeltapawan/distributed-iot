"""
metadata.py - Device registry built from DataNiz metadata.

For every device stream, the registry records:
  * identity      - asset_uid (device ID), parent uid, board name, device name
  * type          - refrigerator / dishwasher, from the DataNiz device name,
                    the metadata table and, as a fallback, which sensors exist
  * sensors       - which payload key holds which measurement (current,
                    moisture, humidity, water flow) and its unit
  * ownership     - which house OWNS the device (House A or House B)
  * replication   - whether the device is shared into the local database and,
                    if so, from what time (the sharing start for that device)

Ownership rule (forward-only replication):
  The owner's database holds the device's COMPLETE history. A teammate's
  database only receives the device's data from the moment sharing was
  enabled. So when a device appears in both databases, the database where it
  appears EARLIEST is its owner, and the later first-timestamp in the other
  database is the moment replication (sharing) began. Overrides in
  config.json take priority if this ever needs to be corrected by hand.
"""

import json
import re
from pathlib import Path

RESERVED_KEYS = {"timestamp", "topic", "parent_asset_uid", "asset_uid", "board_name"}
UUID_TAIL = re.compile(r"\s*[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\s*$", re.I)

# (sensor kind, keywords) - checked in order against the sensor's payload key.
SENSOR_KINDS = [
    ("moisture", ("moisture",)),
    ("water_flow", ("water", "yf-s201", "flow")),
    ("current", ("ammeter", "acs712", "current")),
    ("humidity", ("dht11", "dht22", "thermistor", "humidity")),
]


def classify_sensor(key):
    k = key.lower()
    for kind, words in SENSOR_KINDS:
        if any(w in k for w in words):
            return kind
    return None


def strip_uuid(text):
    return UUID_TAIL.sub("", text or "").strip()


def device_name_from_sensor_key(key):
    """'ACS712 - Ammeter - Smart Refrigerator 1 <uuid>' -> 'Smart Refrigerator 1'."""
    parts = [p.strip() for p in key.split(" - ")]
    return strip_uuid(parts[-1]) if len(parts) >= 3 else None


def guess_device_type(*texts, sensor_kinds=()):
    joined = " ".join(t for t in texts if t).lower()
    if "dishwasher" in joined:
        return "dishwasher"
    if "refrigerator" in joined or "fridge" in joined:
        return "refrigerator"
    if "water_flow" in sensor_kinds:
        return "dishwasher"
    if "moisture" in sensor_kinds:
        return "refrigerator"
    return "unknown"


class Device:
    def __init__(self, uid):
        self.uid = uid
        self.parent_uid = None
        self.board_name = None
        self.name = None
        self.type = "unknown"
        self.sensors = {}             # kind -> payload key
        self.metadata = []            # matching rows from DataNiz metadata tables
        self.first_seen = {}          # role ("local"/"peer") -> first epoch ts in that DB
        self.last_seen = {}
        self.rows = {}
        self.owner_role = None        # "local" or "peer"
        self.house = None
        self.replicated_from = None   # epoch ts when the local replica begins (peer devices)

    @property
    def shared_into_local(self):
        return self.owner_role == "peer" and "local" in self.first_seen

    def describe(self):
        sharing = "own device"
        if self.owner_role == "peer":
            sharing = "shared to local DB" if self.shared_into_local else "NOT shared (remote only)"
        return f"{self.name} [{self.type}] uid={self.uid[:8]}... owner={self.house} ({sharing})"


class DeviceRegistry:
    def __init__(self, sources, config):
        self.sources = sources                    # {"local": DataSource, "peer": DataSource}
        self.config = config
        self.devices = {}                         # uid -> Device
        self.errors = {}                          # role -> error message (unreachable DB)

    def build(self):
        inventories = {}
        for role, src in self.sources.items():
            try:
                inventories[role] = src.device_inventory()
            except Exception as e:                # unreachable DB: keep going with what we have
                self.errors[role] = str(e)
                inventories[role] = []
                print(f"[registry] {src.house} database unavailable: {e}")

        for role, rows in inventories.items():
            for row in rows:
                dev = self.devices.setdefault(row["uid"], Device(row["uid"]))
                dev.parent_uid = dev.parent_uid or row["parent_uid"]
                dev.board_name = dev.board_name or row["board_name"]
                dev.first_seen[role] = float(row["first_ts"])
                dev.last_seen[role] = float(row["last_ts"])
                dev.rows[role] = int(row["n_rows"])
                payload = row["sample_payload"] or {}
                for key in payload:
                    if key in RESERVED_KEYS:
                        continue
                    kind = classify_sensor(key)
                    if kind and kind not in dev.sensors:
                        dev.sensors[kind] = key
                        dev.name = dev.name or device_name_from_sensor_key(key)

        self._attach_metadata_tables()
        cache = self._load_cache() if self.errors else {}
        overrides = dict(cache)
        overrides.update(self.config.get("ownership_overrides", {}))
        for dev in self.devices.values():
            dev.name = dev.name or strip_uuid(dev.board_name) or dev.uid[:8]
            meta_text = " ".join(str(v) for m in dev.metadata for v in m.values())
            dev.type = guess_device_type(dev.name, dev.board_name, meta_text,
                                         sensor_kinds=dev.sensors.keys())
            dev.owner_role = overrides.get(dev.uid) or self._infer_owner(dev)
            dev.house = self.sources[dev.owner_role].house
            if dev.shared_into_local:
                dev.replicated_from = dev.first_seen["local"]
        if not self.errors:
            self._save_cache()
        return self

    # Ownership is remembered in a small cache file so that, if the teammate's
    # database is temporarily unreachable, their replicated devices are still
    # labeled with the right house (and the answer is flagged as incomplete).
    CACHE_FILE = Path(__file__).with_name("ownership_cache.json")

    def _save_cache(self):
        data = {uid: d.owner_role for uid, d in self.devices.items()}
        try:
            self.CACHE_FILE.write_text(json.dumps(data, indent=1), encoding="utf-8")
        except OSError:
            pass

    def _load_cache(self):
        try:
            return json.loads(self.CACHE_FILE.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    def _infer_owner(self, dev):
        if "local" in dev.first_seen and "peer" in dev.first_seen:
            # Earliest data = the owner's full history; the other DB is a replica.
            return "local" if dev.first_seen["local"] <= dev.first_seen["peer"] else "peer"
        if "peer" in dev.first_seen:
            return "peer"
        if "local" in dev.first_seen and "peer" in self.errors:
            # Can't compare with the peer DB right now; use the hint from config.
            hinted = set(self.config.get("peer_device_uids", []))
            return "peer" if dev.uid in hinted else "local"
        return "local"

    def _attach_metadata_tables(self):
        """Link rows from each DataNiz metadata table to devices by their uids."""
        for src in self.sources.values():
            if src.role in self.errors:
                continue
            for row in src.metadata_rows():
                text = str(row).lower()
                for dev in self.devices.values():
                    ids = [dev.uid, dev.parent_uid]
                    if any(i and i.lower() in text for i in ids):
                        dev.metadata.append(row)

    # ---- helpers used by the query engine ----

    def by_type(self, device_type, sensor_kind=None):
        out = [d for d in self.devices.values() if d.type == device_type]
        if sensor_kind:
            out = [d for d in out if sensor_kind in d.sensors]
        return sorted(out, key=lambda d: (d.house, d.name))

    def houses(self):
        return [self.sources["local"].house, self.sources["peer"].house]

    def sharing_start(self):
        """Earliest moment any peer device started replicating into the local DB."""
        starts = [d.replicated_from for d in self.devices.values() if d.replicated_from]
        return min(starts) if starts else None
