import sqlite3

from influxdb_client import Point, WritePrecision


MINUTE_MS = 60_000
ALLOWED_LATENESS_MS = 60_000


class MinuteWindows:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS samples (
                minute_ms INTEGER NOT NULL,
                device_id TEXT NOT NULL,
                device_type TEXT NOT NULL,
                zone TEXT NOT NULL,
                ts_device INTEGER NOT NULL,
                seq INTEGER NOT NULL,
                value REAL NOT NULL,
                PRIMARY KEY (minute_ms, device_id, ts_device, seq)
            );

            CREATE TABLE IF NOT EXISTS progress (
                id INTEGER PRIMARY KEY,
                max_event_ms INTEGER NOT NULL
            );

            INSERT OR IGNORE INTO progress VALUES (1, 0);
        """)

    def process(self, events, write_points):
        max_event_ms = self.db.execute(
            "SELECT max_event_ms FROM progress WHERE id = 1"
        ).fetchone()[0]

        late_count = 0

        with self.db:
            for event in events:
                ts = int(event["ts_device"])
                minute = (ts // MINUTE_MS) * MINUTE_MS
                watermark = max_event_ms - ALLOWED_LATENESS_MS

                if minute + MINUTE_MS <= watermark:
                    late_count += 1
                    continue

                self.db.execute(
                    """
                    INSERT OR IGNORE INTO samples
                    (minute_ms, device_id, device_type, zone, ts_device, seq, value)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        minute, event["device_id"], event["device_type"],
                        event["zone"], ts, event["seq"], event["value"],
                    ),
                )
                max_event_ms = max(max_event_ms, ts)

            self.db.execute(
                "UPDATE progress SET max_event_ms = ? WHERE id = 1",
                (max_event_ms,),
            )

        # O fereastră se închide când sfârșitul ei a trecut de watermark.
        last_closed_start = max_event_ms - ALLOWED_LATENESS_MS - MINUTE_MS

        rows = self.db.execute(
            """
            SELECT minute_ms, device_id, device_type, zone, AVG(value), COUNT(*)
            FROM samples
            WHERE minute_ms <= ?
            GROUP BY minute_ms, device_id, device_type, zone
            ORDER BY minute_ms, device_id
            """,
            (last_closed_start,),
        ).fetchall()

        if rows:
            points = []
            for minute, device, domain, zone, mean, count in rows:
                point = (
                    Point("sensor_minute")
                    .tag("device_id", device)
                    .tag("device_type", domain)
                    .tag("zone", zone)
                    .field("mean_value", float(mean))
                    .field("sample_count", int(count))
                    .time(minute, WritePrecision.MS)
                )
                points.append(point)

            for start in range(0, len(points), 2000):
                write_points(points[start:start + 2000])

            # Ștergem datele locale doar după confirmarea scrierii agregatelor.
            with self.db:
                self.db.execute(
                    "DELETE FROM samples WHERE minute_ms <= ?",
                    (last_closed_start,),
                )

        return len(rows), late_count

    def close(self):
        self.db.close()