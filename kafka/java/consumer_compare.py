"""Runs the scripts of ../testdata/consumer_scripts.txt with the Java and the Blood consumer and shows where they differ.
consumer_compare.py <folder of jars> <Blood program> [part of a script's name ..]; the broker comes from consumer_broker.sh and `Consume.java .. setup`."""
import concurrent.futures, difflib, os, pathlib, re, subprocess, sys, time

here = pathlib.Path(__file__).parent
jars, blood, wanted = sys.argv[1], sys.argv[2], sys.argv[3:]
scripts = []
for line in (here.parent / "testdata/consumer_scripts.txt").read_text().splitlines():
    if line.startswith("--"):
        scripts[-1][2].append(line)
    elif line.startswith("== "):
        head = line[3:].split(" ")
        scripts.append((head[0], head[1:], []))
    else:
        scripts[-1][2].append(line)

def run(args, name, script):
    try:
        done = subprocess.run(args, input="\n".join(script) + "\n", stdout=subprocess.PIPE, stderr=subprocess.STDOUT if args[0] == blood else subprocess.DEVNULL, text=True, timeout=150)
        return done.stdout.replace(name, "$").replace("localhost:29692", "blood-kafka-consumer:9094").splitlines()
    except subprocess.TimeoutExpired as e:
        return (e.stdout or b"").decode().replace(name, "$").splitlines() + ["(did not end in 150 s)"]

def java(name, config, script): return run(["sh", str(here / "run.sh"), jars, "blood-kafka-consumer-net", "Consume.java", "blood-kafka-consumer:9094", name, *config], name, script)
def mine(name, config, script): return run([blood, "consume", "localhost:29692", name, *config], name, script)

def member(who, name, config, script, began):
    """@N in a script is N seconds after the start of the group."""
    timed = [re.sub(r"@([0-9.]+)", lambda m: str(int((began + SLOW * float(m[1])) * 1000)), l) for l in script]
    return [re.sub(r"until [0-9]+", "until", l) for l in who(name, config, timed)]

PAIRS = {"jb": "java+blood", "bj": "blood+java", "bb": "blood+blood"}
if os.environ.get("AGAIN"): PAIRS["jj "] = "java+java again"  # tells whether the script itself always ends the same

# Seconds until the group starts, for Java to be up, and how much slower than written it runs.
START, SLOW = 15, float(os.environ.get("SLOW", "2"))

def group(name, config, first, second, pair):
    """One group of two members, each in its own process. What each saw comes out one after the other."""
    began, full = time.time() + START, f"{name}-{pair.strip()}{len(pair)}-{os.getpid()}"
    who = [java if p == "j" else mine for p in pair.strip()]
    with concurrent.futures.ThreadPoolExecutor(2) as two:
        a = two.submit(member, who[0], full, [*config, "client.id=a"], first, began)
        b = two.submit(member, who[1], full, [*config, "client.id=b"], second, began)
        return ["-- first"] + a.result() + ["-- second"] + b.result()

def both(one):
    """(name, what Java alone does, what is compared with it)"""
    name, config, script = one
    if "--" in script:
        i = script.index("--")
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(group, name, config, script[:i], script[i + 1:], pair) for pair in ("jj", *PAIRS)]
            jj, *others = [j.result() for j in jobs]
        return [(f"{name} {pair}", jj, other) for pair, other in zip(PAIRS.values(), others)]
    return [(name, java(f"{name}-java-{os.getpid()}", config, script), mine(f"{name}-blood-{os.getpid()}", config, script))]

same = total = 0
picked = [s for s in scripts if not wanted or any(w in s[0] for w in wanted)]
with concurrent.futures.ThreadPoolExecutor(2) as pool:
    for name, expected, got in (r for rows in pool.map(both, picked) for r in rows):
        total += 1
        if os.environ.get("KEEP"):
            for side, lines in (("java", expected), ("other", got)): (pathlib.Path(os.environ["KEEP"]) / f"{name.replace(' ', '-')}.{side}").write_text("\n".join(lines) + "\n")
        if expected == got:
            same += 1
            continue
        print(f"== {name}", flush=True)
        print("\n".join(l for l in difflib.unified_diff(expected, got, "java", "blood", lineterm="", n=2) if not l.startswith(("---", "+++"))), flush=True)
print(f"{same} of {total} are the same")
