"""
timeseries.py - Time-ordered index used to merge data from several databases.

Data for one sensor can come from two places:
  * the local database (own data, or the teammate's data replicated by DataNiz
    after sharing began), and
  * the teammate's original database (pre-sharing history fetched on demand).

TimeSeriesIndex keeps, for every (device, sensor kind), a list of readings
sorted by timestamp:
  * insertion uses binary search (bisect) to find the slot: O(log n) search,
  * duplicates (same device + same timestamp arriving from both databases)
    are detected with the same binary search and dropped, so a reading is
    never counted twice,
  * range queries ("readings between t1 and t2") use two binary searches, so
    the hour / week / month windows are cut from one fetch in O(log n) each
    instead of re-querying or re-scanning the data.
"""

from bisect import bisect_left


class SensorSeries:
    """Sorted readings of one sensor on one device."""

    def __init__(self):
        self.times = []     # sorted epoch seconds
        self.values = []    # value at the same position
        self.sources = []   # where each reading came from (e.g. "local", "peer")

    def insert(self, ts, value, source):
        i = bisect_left(self.times, ts)
        if i < len(self.times) and abs(self.times[i] - ts) < 1e-6:
            return False    # duplicate reading (already present from another DB)
        self.times.insert(i, ts)
        self.values.insert(i, value)
        self.sources.insert(i, source)
        return True

    def range(self, start, end):
        """Return (times, values, sources) with start <= t < end."""
        lo = bisect_left(self.times, start)
        hi = bisect_left(self.times, end)
        return self.times[lo:hi], self.values[lo:hi], self.sources[lo:hi]

    def __len__(self):
        return len(self.times)


class TimeSeriesIndex:
    """All sensor series, keyed by (device_uid, sensor_kind)."""

    def __init__(self):
        self._series = {}
        self.duplicates_dropped = 0

    def add(self, device_uid, kind, ts, value, source):
        series = self._series.setdefault((device_uid, kind), SensorSeries())
        if not series.insert(ts, value, source):
            self.duplicates_dropped += 1

    def get(self, device_uid, kind):
        return self._series.get((device_uid, kind), SensorSeries())
