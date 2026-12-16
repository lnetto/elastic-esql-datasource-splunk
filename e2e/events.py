#!/usr/bin/env python3
"""Test events for the e2e Splunk, as HEC /services/collector/event batches (newline-separated JSON).

    events.py <index> <batch> <base epoch s> <count>

Deterministic: the same arguments always give the same events. Hosts, sources and sourcetypes vary per event;
some sources are file paths (log.file.path), some aren't; every event has indexed fields (user, seq), every
tenth a multi-valued one (labels). Times are <base> + 37 s per event, with milliseconds.
"""
import json
import sys

index, batch, base, count = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
users = ["alice", "bob", "carol", "dave", "erin"]
hosts = ["web-01", "web-02", "db-01"]
for j in range(count):
    t = base + 37 * j
    fields = {"user": users[j % 5], "seq": str(j)}
    if j % 10 == 0:
        fields["labels"] = ["red", "blue"]
    st = "e2e:json" if j % 4 == 0 else "e2e:text"
    raw = (json.dumps({"seq": j, "batch": batch, "msg": f"hello {index} {batch} {j}"}, separators=(",", ":"))
           if st == "e2e:json" else f"{batch} event {j} for {index} level=info")
    print(json.dumps({
        "time": f"{t}.{(j * 7) % 1000:03d}",
        "index": index,
        "host": hosts[j % 3],
        "source": "/var/log/app/app.log" if j % 2 == 0 else "e2e:generator",
        "sourcetype": st,
        "event": raw,
        "fields": fields,
    }, separators=(",", ":")))
