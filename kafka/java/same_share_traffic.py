"""Compares the requests of two share consumers in a log of Proxy.java: same_share_traffic.py <log> <prefix of one> <of the other>.
Ids are numbered in the order in which they appear, and epochs above zero are `n`. A request that is the same as the one
before it of its sort counts once, and a fetch that says nothing new is left out: how often they come depends on the time."""
import re, sys

SORTS = {"SHARE_GROUP_HEARTBEAT": "group", "FIND_COORDINATOR": "group", "SHARE_FETCH": "records", "SHARE_ACKNOWLEDGE": "records", "METADATA": "metadata", "API_VERSIONS": "versions"}
# Which partitions each of two members gets differs from run to run.
SKIPPED = ("pair", "pair2")

# The broker says which of the partitions comes next, so only what is said about each counts.
ANY_ORDER = ("many",)

def said(rows):
    return sorted({f"p{p[0]} {b}" for r in rows for p in re.findall(r"partitionIndex=(\d+),.*?acknowledgementBatches=\[(.*?\]\))?\]", r) for b in re.findall(r"Batch\([^)]*\)", p[1])})

def read(log, prefix):
    rows = [line.rstrip("\n").split("\t", 5) for line in open(log)]
    rows = [r for r in rows if len(r) == 6 and not r[4].startswith(("adminclient", "producer")) and r[4] not in SKIPPED]
    mine = {r[0] for r in rows if prefix in r[5]}
    ids, found = {}, {}
    def number(m):
        return f"{m[1]}=" + (m[2] if m[2] in ("null", "A" * 22) else ids.setdefault(m[2], f"id{len(ids)}"))
    for connection, _, api, version, client, fields in rows:
        if connection not in mine: continue
        fields = re.sub(r"\b(memberId|topicId|clusterId)='?([\w-]+)'?", number, fields.replace(prefix, ""))
        fields = re.sub(r"\b(memberEpoch|shareSessionEpoch)=[1-9]\d*", r"\1=n", fields)
        if api == "SHARE_FETCH" and "shareSessionEpoch=n" in fields and "topics=[], forgottenTopicsData=[]" in fields: continue
        out = found.setdefault((client, SORTS[api]), [])
        text = f"{api} {version} {fields}"
        if not out or out[-1] != text: out.append(text)
    return found

log, a, b = sys.argv[1:]
one, other = read(log, a), read(log, b)
ids = re.compile(r"\bid\d+")
def plain(rows):
    seen = {}
    return [ids.sub(lambda m: seen.setdefault(m[0], f"id{len(seen)}"), r) for r in rows]
bad = 0
for key in dict.fromkeys([*one, *other]):
    x, y = plain(one.get(key, [])), plain(other.get(key, []))
    if key[0] in ANY_ORDER and key[1] == "records": x, y = said(x), said(y)
    if x == y: print(f"{' '.join(key)}: same, {len(x)} requests"); continue
    bad += 1
    print(f"{' '.join(key)}: DIFFERENT")
    for i in range(max(len(x), len(y))):
        p, q = (x[i] if i < len(x) else "-"), (y[i] if i < len(y) else "-")
        print(f"  = {p[:110]}" if p == q else f"  1 {p}\n  2 {q}")
sys.exit(bad > 0 or not one)
