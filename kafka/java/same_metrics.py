"""Compares what metrics.sh collected: same_metrics.py <its folder>. Values that follow from time are only counted."""
import collections
import pathlib
import sys

out = pathlib.Path(sys.argv[1])
differs = False


def of(case, who):
    rows = {}
    for line in (out / f"{case}-.{who}.txt").read_text().replace(f"{who}-", "").splitlines():
        parts = line.split("\t")
        if len(parts) == 4:
            rows[tuple(parts[:3])] = parts[3]
    return rows


for case in ("plain", "safe", "refused", "admin"):
    java, blood = of(case, "java"), of(case, "blood")
    same = sum(java[name] == blood.get(name) for name in java)
    print(f"{case}: {len(java)} metrics in Java, {len(blood)} here, {same} values the same")
    for name in sorted(java.keys() ^ blood.keys()):
        differs = True
        print("  only in", "Java:" if name in java else "Blood:", *name)

pushes, kinds = collections.Counter(), collections.defaultdict(set)
for line in (out / "pushes.txt").read_text().splitlines():
    parts = line.split("\t")
    who = parts[1].split("-")[0]
    client = parts[1].split("-", 1)[1]
    if parts[0] == "PUSH":
        pushes[client, who] += 1
    else:
        kinds[client, who].add(tuple(p.replace(f"{who}-", "") for p in parts[2:-1]))
for client in sorted({c for c, _ in pushes}):
    java, blood = kinds[client, "java"], kinds[client, "blood"]
    print(f"{client}: {pushes[client, 'java']} pushes from Java, {pushes[client, 'blood']} from here, {len(java)} and {len(blood)} metrics")
    for name in sorted(java ^ blood):
        differs = True
        print("  only in", "Java:" if name in java else "Blood:", *name)
sys.exit(differs)
