"""Compares what share_metrics.sh collected: same_share_metrics.py <its folder>. Shows every name that only one has, and
every value that differs: the ones that follow from time do."""
import collections
import pathlib
import sys

out = pathlib.Path(sys.argv[1])
differs = False


def only(java, blood):
    global differs
    for name in sorted(java ^ blood):
        differs = True
        print("  only in", "Java:" if name in java else "Blood:", *name)


for case in ("plain", "safe", "refused"):
    java, blood = ({tuple(p[:3]): p[3] for p in (line.split("\t") for line in (out / f"share-{case}.{who}.txt").read_text().splitlines()) if len(p) == 4} for who in ("java", "blood"))
    print(f"{case}: {len(java)} metrics in Java, {len(blood)} here, {sum(java[n] == blood.get(n) for n in java)} values the same")
    only(java.keys(), blood.keys())
    for name in sorted(java.keys() & blood.keys()):
        if java[name] != blood[name]:
            print("  ", *name[1:], "Java", java[name][:9], "Blood", blood[name][:9])
    # Java logs to the same place.
    said = [[line.replace("org.apache.kafka.common.errors.", "") for line in (out / f"share-{case}.{who}.err").read_text().splitlines() if not line.startswith("[")] for who in ("java", "blood")]
    if said[0] != said[1]:
        differs = True
        print("  they said", *said)

pushes, last, kinds = collections.Counter(), collections.Counter(), collections.defaultdict(set)
for line in (out / "share-pushes.txt").read_text().splitlines():
    parts = line.split("\t")
    who, client = parts[1].split("-", 1)
    if parts[0] == "PUSH":
        pushes[client, who] += 1
        last[client, who] += "last=true" in line
        differs |= "canonical=true" not in line
    else:
        labels = ",".join(l if not l.startswith("group_member_id=") else "group_member_id" for l in parts[4].split(","))
        kinds[client, who].add(tuple(p.replace(f"{who}-", "") for p in (*parts[2:4], labels, parts[5])))
for client in sorted({c for c, _ in pushes}):
    java, blood = kinds[client, "java"], kinds[client, "blood"]
    print(f"{client}: {pushes[client, 'java']} pushes from Java, {pushes[client, 'blood']} from here, {last[client, 'java']} and {last[client, 'blood']} at the end, {len(java)} and {len(blood)} metrics")
    only(java, blood)
sys.exit(differs)
