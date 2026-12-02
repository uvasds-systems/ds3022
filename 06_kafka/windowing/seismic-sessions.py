#!/usr/bin/env python3

"""
Seismic Session Windows (by Flynn Region)

Reads the "seismic-backfill" topic (7 days, from seismic-backfill.py) and
groups earthquakes into SESSION windows, keyed by Flynn region. A session is a
burst of activity in one region: it stays open as long as each new quake
arrives within GAP_HOURS (origin time) of the previous one, and closes once a
gap that long passes with nothing new. Unlike tumbling windows, sessions have
no fixed size; their length is set by the data.

Filters:
  - magnitude: only quakes with mag > MIN_MAG (i.e. 4.0+) are kept
  - activity:  sessions with fewer than MIN_EVENTS quakes are discarded

Each closed session is appended to the `sessions` list (and printed) as a dict
with its region, start/end, count, max magnitude, and its list of events.

Two phases (same as seismic-1h-tumbles.py):
  1. History: replay the whole topic, then close every session that has ended.
  2. Live:    keep consuming; once a second, close any session whose last
     quake is more than GAP_HOURS older than (now - GRACE_MIN).

Each event appears in Kafka several times (create, updates, backfill), so each
region stores {unid: (ts, mag)}: duplicates collapse and the latest mag wins.
"""

import os
import json
from datetime import datetime, timezone
from collections import defaultdict
from confluent_kafka import TopicPartition, OFFSET_BEGINNING
from quixstreams import Application

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "127.0.0.1:19092,127.0.0.1:29092,127.0.0.1:39092")
TOPIC = "seismic-backfill"
GAP_HOURS = 6           # inactivity gap (origin time) that ends a session
MIN_MAG = 3.9           # drop quakes at or below this magnitude
MIN_EVENTS = 3          # drop sessions with fewer quakes than this (low activity)
GRACE_MIN = 30          # how long to wait for late reports before closing a session
HISTORY_HOURS = 24 * 7  # ignore events older than this (matches the 7-day backfill)
GAP_SEC = GAP_HOURS * 3600

# Kafka app; offsets are never committed, so every run replays the full history
app = Application(
    broker_address=KAFKA_BROKER,
    consumer_group="seismic-sessions",
    auto_offset_reset="earliest",
    consumer_extra_config={"broker.address.family": "v4", "enable.auto.commit": False},
)

regions = defaultdict(dict)  # flynn_region -> {unid: (ts, mag)} for not-yet-closed quakes
sessions = []                # aggregated output: one dict per closed, kept session
stats = {"dropped_small": 0, "late": 0}
watermark = None             # None during history replay; set once sessions start closing


# Format an epoch timestamp as UTC text
def fmt(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M")


# Sort one region's quakes by origin time and split wherever the gap exceeds GAP_SEC.
# Sorting first makes this tolerant of out-of-order arrival across partitions.
def sessionize(events):
    out = []
    for unid, (ts, mag) in sorted(events.items(), key=lambda kv: kv[1][0]):
        if out and ts - out[-1][-1][1] <= GAP_SEC:
            out[-1].append((unid, ts, mag))
        else:
            out.append([(unid, ts, mag)])
    return out


# Build the aggregate record for one session and print it
def record(region, events):
    s = {
        "region": region,
        "start": fmt(events[0][1]),
        "end": fmt(events[-1][1]),
        "count": len(events),
        "max_mag": max(m for _, _, m in events),
        "events": [{"unid": u, "time": fmt(t), "mag": m} for u, t, m in events],
    }
    sessions.append(s)
    print(f"{s['start']} -> {s['end']} UTC | {region:35.35} | n={s['count']:3d} | max=M{s['max_mag']:.1f}")
    print(f"    mags: {[e['mag'] for e in s['events']]}")


# Close every session whose last quake is more than GAP_SEC behind the watermark;
# keep it if it meets MIN_EVENTS, otherwise count it as low activity and discard
def emit_closed(wm):
    global watermark
    watermark = wm
    closed = []
    for region in list(regions):
        for s in sessionize(regions[region]):
            if s[-1][1] + GAP_SEC > wm:
                continue                     # still open
            for unid, _, _ in s:
                del regions[region][unid]
            if len(s) >= MIN_EVENTS:
                closed.append((region, s))
            else:
                stats["dropped_small"] += 1
        if not regions[region]:
            del regions[region]
    for region, s in sorted(closed, key=lambda rs: rs[1][0][1]):  # print in start order
        record(region, s)


# Add one Kafka message to its region; return True if it was stored
def handle(raw):
    try:
        p = json.loads(raw)["data"]["properties"]
        ts = datetime.fromisoformat(p["time"].replace("Z", "+00:00")).timestamp()
        unid, region, mag = p["unid"], p["flynn_region"], p.get("mag")
    except (KeyError, ValueError, TypeError) as e:
        print(f"  skipping malformed message: {e}")
        return False

    if ts < datetime.now(timezone.utc).timestamp() - HISTORY_HOURS * 3600:
        return False
    # Magnitude filter; also removes a quake whose update revised it down to <= MIN_MAG
    if mag is None or mag <= MIN_MAG:
        if region in regions:
            regions[region].pop(unid, None)
        return False
    # Late: its session would already be closed, and no open quake in the region is near it
    if watermark is not None and ts + GAP_SEC <= watermark and \
            not any(abs(t - ts) <= GAP_SEC for t, _ in regions[region].values()):
        stats["late"] += 1
        print(f"  LATE, dropped: {unid} M{mag} origin {p['time']} ({region})")
        return False
    regions[region][unid] = (ts, mag)
    return True


# Poll once; return the message value, or None if the topic is idle
def poll_value(consumer):
    msg = consumer.poll(timeout=1.0)
    if msg is None:
        return None
    if msg.error():
        print(f"Kafka error: {msg.error()}")
        return b""
    return msg.value()


# Replay history, close finished sessions, then stream live sessions until Ctrl-C
def run():
    now = lambda: datetime.now(timezone.utc).timestamp()
    try:
        with app.get_consumer() as consumer:
            # Assign every partition at offset 0 directly (no group rebalance, no commits)
            parts = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
            consumer.assign([TopicPartition(TOPIC, p, OFFSET_BEGINNING) for p in parts])
            print(f"Replaying '{TOPIC}' ({len(parts)} partitions) on {KAFKA_BROKER}")
            print(f"Sessions: gap={GAP_HOURS}h, mag>{MIN_MAG}, min_events={MIN_EVENTS}\n")

            # Phase 1: read until a 1 s poll comes back empty (history exhausted)
            kept = 0
            while (value := poll_value(consumer)) is not None:
                if value:
                    kept += handle(value)
            print(f"History: {kept} quakes above M{MIN_MAG} across {len(regions)} regions\n")
            emit_closed(now() - GRACE_MIN * 60)
            print(f"\n{len(sessions)} sessions kept, {stats['dropped_small']} low-activity sessions dropped")

            # Phase 2: keep consuming; close sessions by wall clock minus grace
            print(f"\n--- live: sessions close {GAP_HOURS}h + {GRACE_MIN}min after their last quake ---\n")
            while True:
                if value := poll_value(consumer):
                    handle(value)
                emit_closed(now() - GRACE_MIN * 60)
    except KeyboardInterrupt:
        print(f"Stopped | sessions={len(sessions)} dropped_small={stats['dropped_small']} late={stats['late']}")
    except Exception as e:
        print(f"Error consuming from Kafka: {e}")


if __name__ == "__main__":
    run()
