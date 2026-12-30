"""Compares what consumer_metrics.sh collected: same_consumer_metrics.py <its folder>. Fails for a name that only one has
and for a value that differs although time does not decide it. In the case with TLS that can be chance: when a session
ends while a fetch waits and a push is behind it, the broker closes the connection, to Java as well, and no more is pushed."""
import collections
import pathlib
import re
import sys

# How long a thing took, how often it was done in that time and how many bytes went for it.
TIMED = re.compile(r"(rate|ratio|ratio-avg|rate-per-hour|seconds-ago|start-time-ms|ns-total|ns-avg|(latency|time|time-between-poll|time-between-network-thread-poll|time-ms|size|age)-(avg|max|total)|age-ms|(incoming|outgoing)-byte-total|(select|request|response|network-io|heartbeat|fetch|successful-reauthentication)-total)$")

out = pathlib.Path(sys.argv[1])
differs = False


def only(java, blood):
    global differs
    for name in sorted(java ^ blood):
        differs = True
        print("  only in", "Java:" if name in java else "Blood:", *name)


for protocol in ("classic", "consumer"):
    for case in ("group", "quiet", "alone", "safe", "refused"):
        java, blood = ({tuple(p[:4]): p[4] for p in (line.split("\t") for line in (out / f"{protocol}-{case}.{who}.txt").read_text().splitlines()) if len(p) == 5} for who in ("java", "blood"))
        same = [n for n in java if java[n] == blood.get(n)]
        judged = [n for n in java.keys() & blood.keys() if not TIMED.search(n[2]) or n[2].startswith("fetch-size")]
        print(f"{protocol} {case}: {len(java)} metrics in Java, {len(blood)} here, {len(same)} values the same, {len(judged)} judged")
        only(java.keys(), blood.keys())
        for name in sorted(judged):
            if java[name] != blood[name]:
                differs = True
                print("  ", name[0], *name[2:], "Java", java[name][:9], "Blood", blood[name][:9])
        said = [[re.sub(r"^[a-z.]+\.(?=[A-Z])", "", line) for line in (out / f"{protocol}-{case}.{who}.err").read_text().splitlines() if not line.startswith("[") and "org.apache.kafka.common.serialization" not in line] for who in ("java", "blood")]
        if said[0] != said[1]:
            differs = True
            print("  they said", *said)

pushes, last, kinds = collections.Counter(), collections.Counter(), collections.defaultdict(set)
for line in (out / "pushes.txt").read_text().splitlines():
    parts = line.split("\t")
    who, client = parts[1].split("-", 1)
    if parts[0] == "PUSH":
        pushes[client, who] += 1
        last[client, who] += "last=true" in line
        differs |= "canonical=true" not in line
    else:
        labels = re.sub("group_member_id=[^,]+", "group_member_id", parts[4])
        kinds[client, who].add(tuple(p.replace(f"{who}-", "") for p in (*parts[2:4], labels, parts[5])))
for client in sorted({c for c, _ in pushes}):
    java, blood = kinds[client, "java"], kinds[client, "ours"]
    print(f"{client}: {pushes[client, 'java']} pushes from Java, {pushes[client, 'ours']} from here, {last[client, 'java']} and {last[client, 'ours']} at the end, {len(java)} and {len(blood)} metrics")
    only(java, blood)
sys.exit(differs)
