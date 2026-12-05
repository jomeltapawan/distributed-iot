"""
query_engine.py - Distributed query processing for the two-house IoT system.

Steps for every query:
  1. Build the device registry from DataNiz metadata (metadata.py): which
     devices exist, their type, sensors, owning house and replication start.
  2. Select the relevant devices (fridges / dishwashers / every device with an
     ammeter) using that metadata.
  3. PLAN each device's time window (completeness check):
       * own device                -> local DB has the full history
       * teammate device, shared   -> local DB has data only from the sharing
                                      start onward; if the window starts
                                      earlier, the missing pre-sharing part is
                                      fetched from the teammate's original DB
       * teammate device, unshared -> fetched entirely from the teammate's DB
  4. FETCH each planned segment from the right database and merge everything
     into a TimeSeriesIndex (sorted, de-duplicated by timestamp).
  5. CALCULATE per house, convert units (imperial) and times (Pacific), and
     return one text answer that also explains where the data came from.
"""

import statistics
import time

from db import DataSource
from metadata import DeviceRegistry
from timeseries import TimeSeriesIndex
from units import (BTU_PER_KWH, flow_to_liters_per_minute, fmt_pacific,
                   liters_to_gallons, reading_to_amps)

HOUR = 3600
DAY = 24 * HOUR
WINDOWS = [("Past hour", HOUR), ("Past week", 7 * DAY), ("Past month", 30 * DAY)]


class Segment:
    def __init__(self, role, start, end, reason):
        self.role, self.start, self.end, self.reason = role, start, end, reason


class QueryEngine:
    def __init__(self, config):
        self.config = config
        self.sources = {
            "local": DataSource("local", config["local"]),
            "peer": DataSource("peer", config["peer"]),
        }
        self.units = config.get("units", {})
        self.analysis = config.get("analysis", {})

    # ------------------------------------------------------------------ planning

    def plan(self, dev, ws, we):
        """Decide which database(s) hold dev's data for the window [ws, we)."""
        if dev.owner_role == "local":
            return [Segment("local", ws, we, "own device: full history in local DB")]

        if not dev.shared_into_local:
            return [Segment("peer", ws, we, "teammate device not shared: read from its owner's DB")]

        rs = dev.replicated_from
        segments = []
        if ws < rs:
            segments.append(Segment("peer", ws, min(we, rs),
                                    "pre-sharing history is missing locally: fetched from owner's DB"))
        if we > rs:
            start = max(ws, rs)
            # If the local replica stopped updating (sharing turned off, or lag),
            # fetch the newer part from the owner's database as well.
            stale_after = float(self.analysis.get("replica_stale_seconds", 15 * 60))
            local_last = dev.last_seen.get("local", rs)
            peer_last = dev.last_seen.get("peer")
            if peer_last and peer_last > local_last + stale_after and we > local_last + stale_after:
                cut = max(start, local_last + 1e-3)
                if cut > start:
                    segments.append(Segment("local", start, cut, "replicated after sharing began"))
                segments.append(Segment("peer", cut, we, "local replica is behind: newest data from owner's DB"))
            else:
                segments.append(Segment("local", start, we, "replicated into local DB after sharing began"))
        return segments

    # ------------------------------------------------------------------ fetching

    def load(self, registry, devices, kinds, ws, we):
        """Fetch every planned segment and merge into one TimeSeriesIndex.

        Returns (index, notes, complete) where notes describe each device's
        plan and complete is False if a needed database was unreachable."""
        index = TimeSeriesIndex()
        notes = []
        complete = True
        for dev in devices:
            for seg in self.plan(dev, ws, we):
                src = self.sources[seg.role]
                rows = []
                if seg.role in registry.errors:
                    complete = False
                    status = "UNAVAILABLE - result is incomplete"
                else:
                    try:
                        rows = src.fetch_payloads([dev.uid], seg.start, seg.end)
                        status = f"{len(rows)} records"
                    except Exception as e:
                        complete = False
                        status = f"ERROR ({e}) - result is incomplete"
                for ts, _uid, payload in rows:
                    for kind in kinds:
                        key = dev.sensors.get(kind)
                        if key is None or key not in payload:
                            continue
                        try:
                            index.add(dev.uid, kind, ts, float(payload[key]), seg.role)
                        except (TypeError, ValueError):
                            pass   # skip malformed readings
                notes.append(
                    f"  - {dev.house} / {dev.name}: {fmt_pacific(seg.start)} -> {fmt_pacific(seg.end)} "
                    f"from {src.house}'s DB ({'local' if seg.role == 'local' else 'remote'}): "
                    f"{status}. Reason: {seg.reason}."
                )
        return index, notes, complete

    # ------------------------------------------------------------------ helpers

    def units_for(self, dev):
        """Global units from config, overridden by the owning house's own "units" block."""
        merged = dict(self.units)
        merged.update(self.config[dev.owner_role].get("units", {}))
        return merged

    def _amps(self, dev, value):
        u = self.units_for(dev)
        return reading_to_amps(value, u.get("ammeter_unit", "A"),
                               float(u.get("acs712_zero_volts", 2.5)),
                               float(u.get("acs712_volts_per_amp", 0.185)))

    def _registry(self):
        return DeviceRegistry(self.sources, self.config).build()

    @staticmethod
    def _sample_durations(times, window_end, max_gap):
        """Time each sample represents: gap to the next sample, capped at max_gap.
        (Left Riemann sum: a reading holds until the next one arrives.)"""
        if not times:
            return []
        gaps = [b - a for a, b in zip(times, times[1:])]
        typical = statistics.median(gaps) if gaps else max_gap
        durations = [min(g, max_gap) for g in gaps]
        durations.append(min(typical, max_gap, max(window_end - times[-1], 0)))
        return durations

    def _header(self, title, registry, now):
        lines = [title, f"Answered at {fmt_pacific(now)} (all times Pacific)."]
        share = registry.sharing_start()
        lines.append(
            f"DataNiz sharing into {self.sources['local'].house}'s DB began: "
            + (fmt_pacific(share) if share else "no shared teammate data found yet")
        )
        return lines

    def _completeness_line(self, devices, ws, we, label):
        """Per window: is the local DB alone enough? (Uses the same plan as the fetch.)"""
        remote = sorted({f"{d.house}/{d.name}" for d in devices
                         if any(seg.role == "peer" for seg in self.plan(d, ws, we))})
        if not remote:
            return f"  {label}: complete from the local database alone (window is fully after sharing began)."
        return (f"  {label}: local DB alone is NOT complete for {', '.join(remote)} -> "
                f"missing records fetched from the owner's database.")

    @staticmethod
    def _devices_line(devices):
        return "\n".join("  - " + d.describe() for d in devices) or "  (none found)"

    # ------------------------------------------------------------------ Query 1

    def query_fridge_moisture(self):
        now = time.time()
        registry = self._registry()
        fridges = [d for d in registry.by_type("refrigerator")
                   if "moisture" in d.sensors or "humidity" in d.sensors]
        longest = max(w for _, w in WINDOWS)
        index, notes, complete = self.load(registry, fridges, ["moisture", "humidity"], now - longest, now)

        m_unit = self.units.get("moisture_unit", "%")
        measures = [("moisture", f"Moisture meter ({m_unit})"), ("humidity", "Relative humidity (%RH)")]

        lines = self._header("QUERY 1 - Average moisture inside our kitchen fridges", registry, now)
        lines.append("")
        groups = [(h, [d for d in fridges if d.house == h]) for h in registry.houses()]
        groups.append(("Both houses combined", fridges))
        col = "".join(f"{name:>14}" for name, _ in WINDOWS)
        for group_name, devs in groups:
            lines.append(f"{group_name} ({len(devs)} fridge{'s' if len(devs) != 1 else ''})")
            lines.append(f"  {'':28}{col}")
            for kind, label in measures:
                cells = ""
                for _, seconds in WINDOWS:
                    vals = []
                    for d in devs:
                        _, v, _ = index.get(d.uid, kind).range(now - seconds, now)
                        vals.extend(v)
                    cells += f"{(f'{statistics.mean(vals):.2f}') if vals else 'no data':>14}"
                lines.append(f"  {label:28}{cells}")
            lines.append("")

        lines.append("Devices selected using DataNiz metadata:")
        lines.append(self._devices_line(fridges))
        lines.append("Query completeness:")
        for name, seconds in WINDOWS:
            lines.append(self._completeness_line(fridges, now - seconds, now, name))
        lines.append("Data retrieved (largest window):")
        lines.extend(notes)
        lines.append(f"Duplicate readings removed while merging: {index.duplicates_dropped}")
        if m_unit.strip().lower() in ("v", "volts"):
            lines.append("Note: the moisture meter reports its raw analog output in volts (higher/lower voltage = "
                         "wetter/drier depending on the probe); humidity is %RH. Neither has an imperial unit.")
        else:
            lines.append("Note: moisture/humidity are percentages, so no imperial conversion applies.")
        if not complete:
            lines.append("WARNING: a database was unreachable, so this answer is INCOMPLETE.")
        return "\n".join(lines)

    # ------------------------------------------------------------------ Query 2

    def _cycles(self, times, flows_lpm, window_end):
        """Split one dishwasher's readings into wash cycles and return the liters per cycle.

        A cycle is a run of readings with flow above the threshold. Short pauses
        (a dishwasher stops filling between wash and rinse) stay in the same
        cycle; a new cycle starts after more than idle_break_minutes without
        flow (or without readings), or once the cycle reaches cycle_minutes
        (needed for simulated sensors that never report zero flow)."""
        threshold = float(self.analysis.get("flow_threshold_lpm", 0.1))
        max_gap = float(self.analysis.get("max_gap_minutes", 15)) * 60
        idle_break = float(self.analysis.get("idle_break_minutes", 20)) * 60
        max_cycle = float(self.analysis.get("cycle_minutes", 120)) * 60
        durations = self._sample_durations(times, window_end, max_gap)

        cycles, current, cycle_start, last_active = [], None, None, None
        for t, f, dt in zip(times, flows_lpm, durations):
            if f <= threshold:
                continue                      # no water flowing at this reading
            new_cycle = (current is None or t - last_active > idle_break or t - cycle_start >= max_cycle)
            if new_cycle:
                if current is not None:
                    cycles.append(current)
                current, cycle_start = 0.0, t
            current += f * dt / 60.0          # L/min x minutes = liters
            last_active = t
        if current is not None:
            cycles.append(current)
        return cycles

    def query_dishwasher_water(self):
        now = time.time()
        registry = self._registry()
        washers = registry.by_type("dishwasher", "water_flow")
        longest = max(w for _, w in WINDOWS)
        index, notes, complete = self.load(registry, washers, ["water_flow"], now - longest, now)

        lines = self._header("QUERY 2 - Average water consumption per cycle across our smart dishwashers",
                             registry, now)
        lines.append("")
        groups = [(h, [d for d in washers if d.house == h]) for h in registry.houses()]
        groups.append(("Both houses combined", washers))
        for group_name, devs in groups:
            lines.append(f"{group_name} ({len(devs)} dishwasher{'s' if len(devs) != 1 else ''})")
            for label, seconds in WINDOWS:
                liters = []
                for d in devs:
                    t, v, _ = index.get(d.uid, "water_flow").range(now - seconds, now)
                    unit = self.units_for(d).get("water_flow_unit", "L/min")
                    liters.extend(self._cycles(t, [flow_to_liters_per_minute(x, unit) for x in v], now))
                if liters:
                    avg_gal = liters_to_gallons(statistics.mean(liters))
                    total_gal = liters_to_gallons(sum(liters))
                    lines.append(f"  {label:11}: {avg_gal:8.2f} gal/cycle   "
                                 f"({len(liters)} cycle(s), {total_gal:.2f} gal total)")
                else:
                    lines.append(f"  {label:11}: no dishwasher cycles in this window")
            lines.append("")

        lines.append("Devices selected using DataNiz metadata:")
        lines.append(self._devices_line(washers))
        lines.append("Query completeness:")
        for name, seconds in WINDOWS:
            lines.append(self._completeness_line(washers, now - seconds, now, name))
        lines.append("Data retrieved (largest window):")
        lines.extend(notes)
        lines.append(f"Duplicate readings removed while merging: {index.duplicates_dropped}")
        lines.append(
            f"Method: liters = sum(flow in L/min x minutes until next reading); cycle = consecutive readings "
            f"with flow > {self.analysis.get('flow_threshold_lpm', 0.1)} L/min, a new cycle after "
            f"{self.analysis.get('idle_break_minutes', 20)} min without flow, max "
            f"{self.analysis.get('cycle_minutes', 120)} min per cycle; 1 US gal = 3.785 L. "
            "A 'past hour' value can be a partial cycle."
        )
        if not complete:
            lines.append("WARNING: a database was unreachable, so this answer is INCOMPLETE.")
        return "\n".join(lines)

    # ------------------------------------------------------------------ Query 3

    def query_electricity(self):
        now = time.time()
        ws = now - DAY
        registry = self._registry()
        metered = sorted([d for d in registry.devices.values() if "current" in d.sensors],
                         key=lambda d: (d.house, d.name))
        index, notes, complete = self.load(registry, metered, ["current"], ws, now)

        volts = float(self.units.get("mains_voltage", 120))
        max_gap = float(self.analysis.get("max_gap_minutes", 15)) * 60
        typical = self.analysis.get("typical_daily_kwh", {"refrigerator": 1.5, "dishwasher": 1.0})

        per_house, per_device = {}, []
        for d in metered:
            t, v, _ = index.get(d.uid, "current").range(ws, now)
            durations = self._sample_durations(t, now, max_gap)
            kwh = sum(volts * self._amps(d, a) * dt / 3600 / 1000 for a, dt in zip(v, durations))
            hours = sum(durations) / 3600
            per_device.append((d, kwh, hours, len(t)))
            h = per_house.setdefault(d.house, {"kwh": 0.0, "expected": 0.0, "devices": 0})
            h["kwh"] += kwh
            h["devices"] += 1
            h["expected"] += float(typical.get(d.type, 0)) * hours / 24

        houses = registry.houses()
        for h in houses:
            per_house.setdefault(h, {"kwh": 0.0, "expected": 0.0, "devices": 0})
        a, b = houses
        hi, lo = (a, b) if per_house[a]["kwh"] >= per_house[b]["kwh"] else (b, a)
        diff = per_house[hi]["kwh"] - per_house[lo]["kwh"]
        pct = (diff / per_house[lo]["kwh"] * 100) if per_house[lo]["kwh"] > 0 else float("inf")

        lines = self._header("QUERY 3 - Which house consumed more electricity in the past 24 hours?", registry, now)
        lines.append(f"Window: {fmt_pacific(ws)} -> {fmt_pacific(now)}")
        lines.append("")
        if diff == 0:
            lines.append(f"ANSWER: Both houses used the same amount ({per_house[a]['kwh']:.3f} kWh).")
        else:
            pct_txt = f"{pct:.1f}%" if pct != float("inf") else "n/a (other house used 0 kWh)"
            lines.append(f"ANSWER: {hi} consumed more electricity, by {diff:.3f} kWh "
                         f"({diff * BTU_PER_KWH:,.0f} BTU), i.e. {pct_txt} more than {lo}.")
        lines.append("")
        for h in houses:
            lines.append(f"  {h}: {per_house[h]['kwh']:.3f} kWh ({per_house[h]['kwh'] * BTU_PER_KWH:,.0f} BTU) "
                         f"from {per_house[h]['devices']} metered device(s)")
        lines.append("")
        lines.append("Per-device breakdown (ownership from DataNiz metadata):")
        for d, kwh, hours, n in per_device:
            avg_w = kwh * 1000 / hours if hours else 0
            lines.append(f"  - {d.house} / {d.name} [{d.type}]: {kwh:.3f} kWh, avg {avg_w:.0f} W, "
                         f"{n} readings covering {hours:.1f} h")

        lines.append("")
        lines.append("Is either house unusually high?")
        ratio_limit = float(self.analysis.get("unusual_ratio", 1.25))
        lo_kwh = per_house[lo]["kwh"]
        ratio = per_house[hi]["kwh"] / lo_kwh if lo_kwh > 0 else float("inf")
        expected_hi = per_house[hi]["expected"]
        flags = []
        if ratio > ratio_limit:
            flags.append(f"{hi} used {ratio:.2f}x what {lo} used (limit {ratio_limit:.2f}x)")
        if expected_hi > 0 and per_house[hi]["kwh"] > 1.5 * expected_hi:
            flags.append(f"{hi} used {per_house[hi]['kwh'] / expected_hi:.1f}x the typical amount for its "
                         f"appliances ({expected_hi:.2f} kWh expected for the time covered)")
        if per_house[a]["devices"] != per_house[b]["devices"]:
            flags.append("note: the houses have a different number of metered devices")
        if flags:
            lines.extend(f"  - {f}" for f in flags)
        else:
            lines.append(f"  - No: the difference is within {ratio_limit:.2f}x and both houses are near typical usage.")

        lines.append("Query completeness:")
        lines.append(self._completeness_line(metered, ws, now, "Past 24 hours"))
        lines.append("Data retrieved:")
        lines.extend(notes)
        lines.append(f"Duplicate readings removed while merging: {index.duplicates_dropped}")
        lines.append(f"Method: kWh = sum({volts:.0f} V x current (A) x hours until next reading) / 1000, "
                     f"gaps longer than {max_gap / 60:.0f} min are not counted; 1 kWh = 3,412 BTU.")
        if not complete:
            lines.append("WARNING: a database was unreachable, so this answer is INCOMPLETE.")
        return "\n".join(lines)

    # ------------------------------------------------------------------ dispatch

    def run(self, query_id):
        handlers = {1: self.query_fridge_moisture, 2: self.query_dishwasher_water, 3: self.query_electricity}
        return handlers[query_id]()
