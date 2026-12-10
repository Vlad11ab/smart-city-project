from pathlib import Path

p = Path("bridge.py")
s = p.read_text()

s = s.replace(
    "import json",
    "import json\nimport csv",
    1
)

old = '    stop_event = threading.Event()'

new = '''    stop_event = threading.Event()

    audit_path = os.getenv("FAULT_AUDIT")
    audit_file = None
    audit_writer = None

    if audit_path:
        audit_file = open(
            audit_path, "w", newline=""
        )
        audit_writer = csv.writer(audit_file)
        audit_writer.writerow([
            "device_id", "seq", "ts_device",
            "ts_bridge"
        ])
        audit_file.flush()
'''

assert old in s
s = s.replace(old, new, 1)

old = "        if message.qos > 0:"

new = '''        if audit_writer is not None:
            audit_writer.writerow([
                event["device_id"],
                event["seq"],
                event["ts_device"],
                event["ts_bridge"],
            ])
            audit_file.flush()

        if message.qos > 0:'''

assert old in s
s = s.replace(old, new, 1)

old = "        client.disconnect()"

new = '''        client.disconnect()

        if audit_file is not None:
            audit_file.close()'''

assert old in s
s = s.replace(old, new, 1)

p.write_text(s)
print("Fault audit configured.")

