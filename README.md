# CECS 327 – Assignment 8: Distributed End-to-End IoT System

Two smart houses, two DataNiz accounts, two NeonDB databases, one TCP client/server that answers three fixed questions over the **combined, partially replicated** data.

| Role | Student | House | Runs |
|---|---|---|---|
| Server | Jomel Tapawan | House A | `server.py` (+ `inspect_db.py`) |
| Client | Sanchit Kaushik | House B | `client.py` |

## 1. Architecture

```
 House A (Jomel)                                   House B (Partner)
 DataNiz devices: 2 fridges + 1 dishwasher         DataNiz devices: 2 fridges + 1 dishwasher
        │ MQTT (cecs327broker)                             │ MQTT
        ▼                                                  ▼
 NeonDB A  ◄──── DataNiz sharing (forward-only) ────►  NeonDB B
 • all House A history                              • all House B history
 • House B data only AFTER sharing began            • House A data only AFTER sharing began
        ▲                                                  ▲
        │ SQL (local)                                      │ SQL (remote, only for missing history)
        └──────────────────── server.py ───────────────────┘
                                 ▲  TCP (length-prefixed JSON)
                                 │
                             client.py
```

The server's **local** database is House A's NeonDB. The **peer** database is House B's NeonDB, which the server reaches only when the local database cannot answer completely.

## 2. Files

| File | Purpose |
|---|---|
| `client.py` | TCP client. Accepts only the 3 supported queries; rejects anything else; prints the server's answer. |
| `server.py` | Multithreaded TCP server. Re-validates each request, runs it through the query engine, returns one answer. |
| `protocol.py` | 4-byte length prefix + JSON framing so long answers arrive intact over TCP. |
| `queries.py` | The three supported query strings and the matcher (shared by client and server). |
| `query_engine.py` | Distributed query processing: planning, completeness check, fetching, merging, calculations. |
| `metadata.py` | Device registry built from DataNiz metadata: device ID, name, type, sensors, owning house, sharing start. |
| `db.py` | Database access (psycopg2). Device inventory, metadata table and time-filtered reading queries. |
| `timeseries.py` | Sorted, de-duplicated time-series index (binary search) used to merge data from both databases. |
| `units.py` | Unit conversions (L→gal, A→kWh, kWh→BTU) and UTC→Pacific time formatting. |
| `inspect_db.py` | Diagnostic: shows tables, devices, ownership and sharing start in both databases. |
| `config.example.json` | Template configuration. Copy to `config.json` (git-ignored) and add real connection strings. |

## 3. Running the system

Requires Python 3.9+.

```bash
pip install -r requirements.txt
```

**Server machine (House A):**
1. Copy `config.example.json` to `config.json`.
2. Put House A's NeonDB connection string in `local.db_url` and House B's **read-only** connection string in `peer.db_url`. Check the table names with step 3.
3. `python inspect_db.py`: confirm both databases are reachable and every device shows the right house.
4. `python server.py`: listens on the port in `config.json` (default 5050).
5. If the server runs in the cloud or behind a router, open the TCP port (GCP firewall rule / port forwarding + Windows Firewall), as in Assignments 5 and 6.

**Client machine (House B):**
1. `python client.py`
2. Enter the server's public IP and port, then paste one of the supported queries:
   - What is the average moisture inside our kitchen fridges in the past hours, week and month?
   - What is the average water consumption per cycle across our smart dishwashers in the past hour, week and month?
   - Which house consumed more electricity in the past 24 hours, and by how much?

Any other input prints `Sorry, this query cannot be processed. Please try one of the supported queries.` and is never sent to the server. Matching ignores capitalization, extra spaces and a missing question mark.

## 4. How the system connects to and retrieves data

- DataNiz stores every MQTT message as one row with a JSON `payload` column (`timestamp`, `asset_uid`, `parent_asset_uid`, `board_name`, and one key per sensor such as `ACS712 - Ammeter - Smart Refrigerator 1 <id>`).
- `db.py` connects with psycopg2 using each house's NeonDB URL (TLS, `sslmode=require`).
- Filtering happens **inside PostgreSQL**: `WHERE asset_uid = ANY(devices) AND ts >= start AND ts < end`. Only the rows a query needs cross the network.
- The teammate's database is accessed through a **read-only** role. The server can read House B's data but never modify it.

## 5. DataNiz metadata usage

`metadata.py` builds a device registry on every query:

| Need | Metadata used |
|---|---|
| Distinguish House A vs House B | `asset_uid` plus where (and since when) the device appears. The owner's DB has the device's full history; the replica starts later. |
| Identify relevant devices | Device name from the sensor keys / metadata table (`Smart Refrigerator`, `Smart Dishwasher`). Sensor set is the fallback (a water-flow sensor means dishwasher). |
| Local vs shared record | Owner = local DB → own record; owner = peer DB → shared (replicated) record. |
| Window completeness | First timestamp of a peer device in the local DB = the sharing (replication) start for that device. |
| Unit / format differences | Sensor model in the key (ACS712, YF-S201, DHT11) selects the conversion; units are set in `config.json`. Timestamps in seconds, milliseconds or ISO are all normalized. |
| Align timestamps | Every reading is converted to UTC epoch seconds before merging, and to Pacific time for output. |
| Combine results | Readings are grouped by owning house, so a House B fridge counts toward House B whichever DB it came from. |

The DataNiz metadata table (`IoTDataCECS327_metadata`) is read too, and its rows are linked to devices by uid. Its text is used when detecting device type.

## 6. Distributed query processing and completeness

For each relevant device and each requested window `[start, end)`:

| Device | Plan |
|---|---|
| Own device (House A) | Local DB only. It always has the full history. |
| House B device, shared, `start >= sharing_start` | Local replica only. The window is fully covered. |
| House B device, shared, `start < sharing_start` | `[start, sharing_start)` from **House B's DB** (missing pre-sharing history) + `[sharing_start, end)` from the local replica. |
| House B device, replica stopped updating | Newest part fetched from House B's DB. |
| House B device, not shared | Whole window from House B's DB. |

Every segment is inserted into a `TimeSeriesIndex`: a sorted array per (device, sensor) with binary-search insertion. A reading that arrives from both databases (same device, same timestamp) is stored once. The hour/week/month windows are then cut from a single month-long fetch with two binary searches each.

Each answer ends with a **completeness report** listing, per window, whether the local DB was enough, and which database every segment came from (with record counts). If the teammate's DB is unreachable, the answer is computed from what is available and clearly marked **INCOMPLETE**.

## 7. Calculations, units and assumptions

| Query | Formula / assumption |
|---|---|
| Fridge moisture | Arithmetic mean of all readings in the window, per house and combined. Moisture meter and DHT11 relative humidity are both reported in %, so imperial units don't apply. |
| Dishwasher water | YF-S201 flow is in L/min. Liters = Σ flow × minutes until the next reading (capped at 15 min). A cycle is a run of readings with flow > 0.1 L/min; a gap of more than 20 min without flow starts a new cycle; a cycle is capped at 120 min (simulated sensors rarely report 0). Result is in US gallons (1 gal = 3.785 L). |
| Electricity | ACS712 current in A (configurable: A, mA or raw ACS712 volts). kWh = Σ 120 V × A × hours until next reading ÷ 1000. Per house = sum of its devices. Difference is reported in kWh, BTU and %. |
| Unusual usage | A house is flagged if it uses more than 1.25× the other house, or more than 1.5× the typical daily use of its appliances (fridge ≈ 1.5 kWh/day, dishwasher ≈ 1.0 kWh/day, scaled to the hours covered). |
| Time | All windows are relative to the current time. Output is in America/Los_Angeles time (PST in winter). |

## 8. DataNiz sharing

Each teammate shared their devices with the other through DataNiz. Sharing is **forward-only**: after it was enabled, new readings from the teammate's devices are also written into the receiver's database, but earlier readings are not copied. This is why the server must:

1. detect where each device's replica starts (metadata + first timestamp), and
2. fetch any pre-sharing window from the device owner's original database instead of assuming the local DB is complete.

No data is ever exported or merged into one central database. The merge happens only in memory, per query.
