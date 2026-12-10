from pathlib import Path

p = Path("consumer_avro.py")
s = p.read_text()

old = '"ts_consumed_ms", "ts_written_ms", "e2e_ms",'

new = (
    old + '\n'
    '                "json_bytes", "avro_bytes",'
)

assert old in s
s = s.replace(old, new, 1)

old = "                        consumed_at,"

new = """                        consumed_at,
                        len(json.dumps(
                            event, separators=(",", ":")
                        ).encode("utf-8")),
                        len(message.value()),"""

assert old in s
s = s.replace(old, new, 1)

old = "audit.writerow((*row, written_at, written_at - device_ts))"

new = """audit.writerow((
                        *row[:9],
                        written_at,
                        written_at - device_ts,
                        row[9],
                        row[10],
                    ))"""

assert old in s
s = s.replace(old, new, 1)

p.write_text(s)

print("Avro payload metrics configured.")

