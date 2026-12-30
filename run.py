#!/usr/bin/env python3
"""Runs the experiments of the article with plain `docker` commands.

    docker build -t mvm-shop .
    python3 run.py latency|direct|leak|hang|kill|all

Every container is called mvm-*, lives in the network mvm and is removed at the end.
Results are printed and written to results/ (ignored by git).
"""
import json, pathlib, random, statistics, subprocess, sys, time

HERE = pathlib.Path(__file__).parent
CFG = json.loads((HERE / "config.json").read_text())
IMG, NET, PG = "mvm-shop", "mvm", "mvm-pg"
SERVICES = ["catalog", "pricing", "recommendations", "inventory", "payments", "shop"]


def sh(*args, check=True):
    p = subprocess.run(args, capture_output=True, text=True)
    if check and p.returncode:
        raise RuntimeError(f"{' '.join(args)}\n{p.stderr}")
    return p.stdout.strip()


def psql(db, sql):
    return sh("docker", "exec", PG, "psql", "-U", "postgres", "-d", db, "-qAtc", sql)


def url(db):
    return f"postgres://postgres@{PG}:5432/{db}?sslmode=disable"


def clean():
    ids = sh("docker", "ps", "-aq", "--filter", "name=^mvm-").split()
    if ids:
        sh("docker", "rm", "-fv", *ids)
    sh("docker", "network", "rm", NET, check=False)


def setup():
    clean()
    sh("docker", "network", "create", NET)
    sh("docker", "run", "-d", "--name", PG, "--network", NET, "--shm-size", "256m",
       "-e", "POSTGRES_HOST_AUTH_METHOD=trust", CFG["postgres_image"], "-c", "max_connections=300")
    for _ in range(60):
        # The image starts a temporary server first; only the final one listens on TCP.
        if "accepting" in sh("docker", "exec", PG, "pg_isready", "-h", "127.0.0.1", check=False):
            break
        time.sleep(0.5)
    for role in ["monolith"] + SERVICES:
        psql("postgres", f"CREATE DATABASE {role}")
        sh("docker", "run", "--rm", "--network", NET, "-e", f"ROLE={role}", "-e", "POOL=1",
           "-e", f"DATABASE_URL={url(role)}", IMG, "shop", "migrate")


def start(role, db=None, memory=None, restart=False, pool=None, **env):
    args = ["docker", "run", "-d", "--name", f"mvm-{role}", "--network", NET, "--network-alias", role]
    if memory:
        args += ["--memory", memory, "--memory-swap", memory]
    if restart:
        args += ["--restart", "always"]
    env = {"ROLE": role, "POOL": pool or CFG["pool_per_process"], "DATABASE_URL": url(db or role), **env}
    for k, v in env.items():
        args += ["-e", f"{k}={v}"]
    sh(*args, IMG)


def stop_apps():
    ids = [i for r in ["monolith", "direct1", "direct2", "direct3"] + SERVICES
           for i in sh("docker", "ps", "-aq", "--filter", f"name=^mvm-{r}$").split()]
    if ids:
        sh("docker", "rm", "-f", *ids)


def wait(role):
    for _ in range(100):
        if sh("docker", "exec", f"mvm-{role}", "wget", "-qO-", "http://127.0.0.1:8080/health", check=False) == "ok":
            return
        time.sleep(0.1)
    raise RuntimeError(f"{role} did not start")


def up_monolith(**kw):
    start("monolith", **kw)
    wait("monolith")
    return "http://monolith:8080"


def up_services(memory=None, restart=False, recs_env=None, **shop_env):
    for s in SERVICES[:-1]:
        start(s, memory=memory, restart=restart, **(recs_env or {} if s == "recommendations" else {}))
    start("shop", memory=memory, restart=restart, **shop_env)
    for s in SERVICES:
        wait(s)
    return "http://shop:8080"


def load(*args):
    return json.loads(sh("docker", "run", "--rm", "--name", "mvm-load", "--network", NET, IMG, "loadgen", *map(str, args)))


def rss_mb(roles):
    return sum(int(sh("docker", "exec", f"mvm-{r}", "wget", "-qO-", "http://127.0.0.1:8080/rss")) for r in roles) / 1024


def med(rows, key):
    v = [r[key] for r in rows]
    return statistics.median(v), min(v), max(v)


def save(name, data):
    (HERE / "results").mkdir(exist_ok=True)
    (HERE / "results" / f"{name}.json").write_text(json.dumps(data, indent=1))


def latency_round(n):
    c = CFG["latency"]
    variants = {
        "monolith, one after another": lambda: up_monolith(),
        "monolith, reads in parallel": lambda: up_monolith(PARALLEL=1),
        "services, one after another": lambda: up_services(),
        "services, reads in parallel": lambda: up_services(PARALLEL=1),
        "services, one after another, +delay": lambda: up_services(HOP_DELAY_US=c["hop_delay_us"]),
        "services, reads in parallel, +delay": lambda: up_services(PARALLEL=1, HOP_DELAY_US=c["hop_delay_us"]),
    }
    names = list(variants)
    random.Random(n).shuffle(names)
    rows = []
    for name in names:
        base = variants[name]()
        for path in ("page", "checkout"):
            r = load("-urls", f"{base}/{path}", "-rate", c["rate"], "-d", f"{c['seconds']}s", "-warm", f"{c['warm']}s")
            rows.append({"variant": name, "path": path, **r})
        rows[-1]["rss_mb"] = rss_mb(["monolith"] if name.startswith("monolith") else SERVICES)
        rows[-1]["db_connections"] = int(psql("postgres", "SELECT count(*) FROM pg_stat_activity WHERE datname <> 'postgres'"))
        stop_apps()
    return rows


def summary(rows, by, keys):
    groups = {}
    for r in rows:
        groups.setdefault(tuple(r[b] for b in by), []).append(r)
    for g, rs in sorted(groups.items()):
        print("  ".join(g), "|", " ".join(f"{k}={med(rs, k)[0]:.2f} [{med(rs, k)[1]:.2f}-{med(rs, k)[2]:.2f}]" for k in keys if k in rs[0]))


def direct_round(n):
    """One process with one pool against three processes with three pools, no calls between them."""
    c = CFG["direct"]
    paths = ["direct/list", "direct/order", "direct/cart"]

    def three():
        for i in (1, 2, 3):
            start(f"direct{i}", db="monolith", ROLE="direct")
        for i in (1, 2, 3):
            wait(f"direct{i}")
        return ",".join(f"http://direct{i + 1}:8080/{p}" for i, p in enumerate(paths))

    def one(pool):
        base = up_monolith(pool=pool)
        return ",".join(f"{base}/{p}" for p in paths)

    variants = {"1 process, pool 10": lambda: one(10), "1 process, pool 30": lambda: one(30), "3 processes, pool 3x10": three}
    names = list(variants)
    random.Random(n).shuffle(names)
    rows = []
    for name in names:
        r = load("-urls", variants[name](), "-clients", c["clients"], "-d", f"{c['seconds']}s", "-warm", f"{c['warm']}s")
        rows.append({"variant": name, **r})
        stop_apps()
    return rows


def leak(n, which):
    c = CFG["leak"]
    kw = dict(memory=c["memory"], restart=True)
    faulty = {"LEAK_KB": c["leak_kb"]}
    if which == "monolith":
        base, victim = up_monolith(RECS_TIMEOUT_MS=c["recs_timeout_ms"], **faulty, **kw), "monolith"
    elif which == "services, timeout and fallback":
        base, victim = up_services(recs_env=faulty, RECS_TIMEOUT_MS=c["recs_timeout_ms"], **kw), "recommendations"
    else:
        base, victim = up_services(recs_env=faulty, **kw), "recommendations"
    r = load("-urls", f"{base}/checkout", "-rate", c["rate"], "-d", f"{c['seconds']}s", "-warm", "0s")
    r["restarts"] = int(sh("docker", "inspect", "-f", "{{.RestartCount}}", f"mvm-{victim}"))
    stop_apps()
    return {"variant": which, **r}


LEAK_VARIANTS = ["monolith", "services, timeout and fallback", "services, no fallback"]


def hang():
    c = CFG["hang"]
    slow, guard = {"HANG_MS": c["hang_ms"]}, {"RECS_TIMEOUT_MS": c["recs_timeout_ms"]}
    rows = []
    for name, up in {
        "monolith, no timeout": lambda: up_monolith(**slow),
        "monolith, timeout and fallback": lambda: up_monolith(**slow, **guard),
        "services, no timeout": lambda: up_services(recs_env=slow),
        "services, timeout and fallback": lambda: up_services(recs_env=slow, **guard),
    }.items():
        r = load("-urls", f"{up()}/checkout", "-rate", c["rate"], "-d", f"{c['seconds']}s", "-warm", "1s")
        rows.append({"variant": name, **r})
        stop_apps()
    # Critical dependency gone: only possible to test in the split version.
    base = up_services(**guard)
    sh("docker", "kill", "mvm-payments")
    r = load("-urls", f"{base}/checkout", "-rate", c["rate"], "-d", f"{c['seconds']}s", "-warm", "1s")
    rows.append({"variant": "services, payments down", **r})
    stop_apps()
    return rows


def ids(db, sql):
    return set(psql(db, sql).split())


def kill(arch):
    """SIGKILL the process that runs the checkout, start it again, then compare the tables."""
    c = CFG["kill"]
    base = up_monolith() if arch == "monolith" else up_services()
    victim = "mvm-monolith" if arch == "monolith" else "mvm-shop"
    db = (lambda s: "monolith") if arch == "monolith" else (lambda s: s)
    q = {"orders": ("shop", "SELECT id FROM orders"), "payments": ("payments", "SELECT order_id FROM payments"),
         "reservations": ("inventory", "SELECT DISTINCT order_id FROM reservations")}
    for d in {db(v[0]) for v in q.values()}:
        for t in ("orders", "order_items", "payments", "reservations"):
            psql(d, f"DO $$ BEGIN IF to_regclass('{t}') IS NOT NULL THEN TRUNCATE {t}; END IF; END $$")
    rnd = random.Random(7)
    seconds = c["kills"] * 2 + 5
    gen = subprocess.Popen(["docker", "run", "--rm", "--name", "mvm-load", "--network", NET, IMG, "loadgen", "-urls",
                            f"{base}/checkout", "-clients", str(c["clients"]), "-d", f"{seconds}s", "-warm", "0s"],
                           stdout=subprocess.PIPE, text=True)
    time.sleep(2)
    for _ in range(c["kills"]):
        time.sleep(0.6 + rnd.random() * 0.5)
        sh("docker", "kill", "-s", "KILL", victim)
        sh("docker", "start", victim)
    out = json.loads(gen.communicate()[0])
    time.sleep(1)
    got = {k: ids(db(v[0]), v[1]) for k, v in q.items()}
    stop_apps()
    return {"variant": arch, "kills": c["kills"], "orders": len(got["orders"]), "ok": out["ok"],
            "paid_without_order": len(got["payments"] - got["orders"]),
            "reserved_without_order": len(got["reservations"] - got["orders"]),
            "order_without_payment": len(got["orders"] - got["payments"])}


def main():
    what = sys.argv[1] if len(sys.argv) > 1 else "all"
    setup()
    try:
        if what in ("latency", "all"):
            rows = [r for n in range(CFG["latency"]["rounds"]) for r in latency_round(n)]
            save("latency", rows)
            summary(rows, ("path", "variant"), ("p50", "p95", "p99", "failed"))
            summary([r for r in rows if "rss_mb" in r], ("variant",), ("rss_mb", "db_connections"))
        if what in ("direct", "all"):
            rows = [r for n in range(CFG["direct"]["rounds"]) for r in direct_round(n)]
            save("direct", rows)
            summary(rows, ("variant",), ("rps", "p50", "p95", "failed"))
        if what in ("leak", "all"):
            rows = [leak(n, v) for n in range(CFG["leak"]["rounds"]) for v in LEAK_VARIANTS]
            save("leak", rows)
            summary(rows, ("variant",), ("ok", "failed", "restarts", "p99"))
        if what in ("hang", "all"):
            rows = hang()
            save("hang", rows)
            for r in rows:
                print(r)
        if what in ("kill", "all"):
            rows = [kill("monolith"), kill("services")]
            save("kill", rows)
            for r in rows:
                print(r)
    finally:
        clean()


if __name__ == "__main__":
    main()
