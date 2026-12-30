"""Compares the requests of two clients in a log of Proxy.java: same_traffic.py <log> <topic prefix of one> <of the other>.
Left out of the comparison: ids that the broker gives, and requests that repeat because an answer was not ready."""
import re, sys

CLIENTS = ("plain", "one", "none", "new", "txn")

def runs(log):
    """The rows of each run. A run starts with the first of the clients."""
    found, last = [], len(CLIENTS)
    for line in open(log):
        row = line.rstrip("\n").split("\t", 5)
        if len(row) < 6 or row[4] not in CLIENTS: continue
        at = CLIENTS.index(row[4])
        if at < last - 1: found.append([])
        last = at
        found[-1].append(row)
    return found

def requests(rows, prefix):
    out, ids = [], {}
    for _, _, api, version, client, fields in rows:
        fields = fields.replace(prefix, "")
        fields = re.sub(r"\b(producerId|topicId|transactionalProducerId)=([\w-]+)", lambda m: m[1] + "=" + (m[2] if m[2] == "-1" else ids.setdefault(m[2], "id%d" % len(ids))), fields)
        fields = re.sub(r"MemoryRecords\(.*?buffer=.*?\)\)", "records", fields)
        # Java takes partitions in the order of a hash table, which differs from run to run.
        found = re.findall(r"batch\([^)]*\)", fields)
        if found: fields = fields[:fields.index("topicData")] + " ".join(sorted(found))
        out.append((client, f"{api} {version} {fields}"))
    return out

def by_client(found):
    result = {}
    for client, text in found:
        rows = result.setdefault(client, [])
        if not rows or rows[-1] != text: rows.append(text)
    return result

log, a, b = sys.argv[1:]
first, second = runs(log)[-2:]
one, other = by_client(requests(first, a)), by_client(requests(second, b))
bad = 0
for client in dict.fromkeys([*one, *other]):
    x, y = one.get(client, []), other.get(client, [])
    if x == y: print(f"{client}: same, {len(x)} requests"); continue
    bad += 1
    print(f"{client}: DIFFERENT")
    for i in range(max(len(x), len(y))):
        p, q = (x[i] if i < len(x) else "-"), (y[i] if i < len(y) else "-")
        print(f"  = {p[:110]}" if p == q else f"  1 {p}\n  2 {q}")
sys.exit(bad > 0 or not one)
