"""
units.py - Unit conversions and Pacific-time formatting.

All timestamps are handled internally as UTC epoch seconds (float), which is
what DataNiz puts in each payload's "timestamp" field. They are converted to
Pacific time only when building the text answer for the client.
"""

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

PACIFIC = ZoneInfo("America/Los_Angeles")   # PST in winter, PDT in summer

LITERS_PER_US_GALLON = 3.785411784
BTU_PER_KWH = 3412.14


# ---------- time ----------

def to_epoch_seconds(raw):
    """Normalize a DataNiz timestamp (epoch s, epoch ms, or ISO string) to epoch seconds."""
    if raw is None:
        return None
    try:
        value = float(raw)
        return value / 1000.0 if value > 1e11 else value   # > 1e11 means milliseconds
    except (TypeError, ValueError):
        pass
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def fmt_pacific(epoch_seconds):
    """Format epoch seconds as e.g. 'Dec 02, 2026 05:43 PM PST'."""
    if epoch_seconds is None:
        return "n/a"
    dt = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc).astimezone(PACIFIC)
    return dt.strftime("%b %d, %Y %I:%M %p %Z")


# ---------- water ----------

def liters_to_gallons(liters):
    return liters / LITERS_PER_US_GALLON


def flow_to_liters_per_minute(value, unit):
    """Convert a water-flow reading to L/min. Supported units: L/min, L/h, mL/min, gal/min."""
    unit = (unit or "L/min").strip().lower()
    if unit in ("l/min", "lpm"):
        return value
    if unit in ("l/h", "l/hr", "lph"):
        return value / 60.0
    if unit in ("ml/min",):
        return value / 1000.0
    if unit in ("gal/min", "gpm"):
        return value * LITERS_PER_US_GALLON
    raise ValueError(f"Unsupported water flow unit: {unit}")


# ---------- electricity ----------

def reading_to_amps(value, unit, acs712_zero_volts=2.5, acs712_volts_per_amp=0.185):
    """Convert an ammeter reading to amps.

    unit = "A"            reading is already amps
    unit = "mA"           reading is milliamps
    unit = "acs712_volts" reading is the ACS712 analog output voltage; the 5 A
                          module outputs 2.5 V at 0 A and 185 mV per amp.
    """
    unit = (unit or "A").strip().lower()
    if unit == "a":
        amps = value
    elif unit == "ma":
        amps = value / 1000.0
    elif unit == "acs712_volts":
        amps = (value - acs712_zero_volts) / acs712_volts_per_amp
    else:
        raise ValueError(f"Unsupported ammeter unit: {unit}")
    return abs(amps)   # AC current magnitude; direction is irrelevant for energy
