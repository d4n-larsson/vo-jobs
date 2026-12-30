#!/usr/bin/env python3
"""Tests of vo-jobs, the same on both databases (spec 154 of volang).

    VO=/path/to/vo python3 tests/jobs.py [--group NAME]... [--kills N]                  SQLite
    VO=... POSTGRES=/path/to/vo-postgres/src python3 tests/jobs.py --postgres ...       PostgreSQL, in a container it makes

Each group starts tests/app on an empty database. `kills` ends its processes at random moments, N times."""
import argparse
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VO = os.path.abspath(os.environ.get("VO") or shutil.which("vo") or "vo")
FAST = {"lease_ms": 2000, "attempts": 3, "base_ms": 100, "max_ms": 1000, "at_once": 1}
CONTAINER = "vo-jobs-test"
failures = cases = 0


def case(name, ok, detail=""):
    global failures, cases
    cases += 1
    if not ok:
        failures += 1
        print(f"FAIL {name}: {str(detail)[:600]}", flush=True)


class App:
    """The test program in a directory of its own, on SQLite or PostgreSQL."""

    def __init__(self, d, postgres):
        self.d, self.postgres, self.running = d, postgres, []
        os.makedirs(os.path.join(d, "migrations", "app"))
        side = "postgres" if postgres else "sqlite"
        shutil.copytree(os.path.join(ROOT, side), os.path.join(d, "packages", "jobs"), ignore=shutil.ignore_patterns("vo.packages"))
        shutil.copy(os.path.join(ROOT, side, "jobs.sql"), os.path.join(d, "migrations", "app", "0001_jobs.sql"))
        shutil.copy(os.path.join(ROOT, "tests", "app", "runs.sql"), os.path.join(d, "migrations", "app", "0002_runs.sql"))
        text = open(os.path.join(ROOT, "tests", "app", "main.vo")).read()
        if postgres:
            text = (text.replace("import std.sqlite;\n", "").replace("import std.http;", "import postgres.client;\nimport std.http;")
                    .replace("sqlite.", "client.").replace("effects Storage = file.read, file.write;", "effects Storage = net;"))
        open(os.path.join(d, "main.vo"), "w").write(text)
        shutil.copy(os.path.join(ROOT, "tests", "app", "db_postgres.vo" if postgres else "db.vo"), os.path.join(d, "db.vo"))
        if postgres:
            self.package("postgres", os.environ["POSTGRES"])
        self.package("jobs", "packages/jobs")
        self.vo = os.path.join(d, "app")
        r = subprocess.run([VO, "build", "main.vo", "-o", "app"], cwd=d, capture_output=True, text=True)
        assert r.returncode == 0, r.stdout + r.stderr

    def package(self, name, where):
        r = subprocess.run([VO, "package", "main.vo", name, where], cwd=self.d, capture_output=True, text=True)
        assert r.returncode == 0, r.stdout + r.stderr

    def reset(self):
        self.end()
        if self.postgres:
            psql("drop schema public cascade; create schema public")
        else:
            for n in ("jobs.db", "jobs.db-wal", "jobs.db-shm"):
                if os.path.exists(os.path.join(self.d, n)):
                    os.remove(os.path.join(self.d, n))
        self("setup")

    def __call__(self, *args):
        r = subprocess.run([self.vo, *map(str, args)], cwd=self.d, capture_output=True, text=True)
        assert r.returncode == 0, (args, r.stdout, r.stderr)
        return r.stdout

    def rows(self, sql):
        return [line.split("|") for line in self("show", sql).splitlines()]

    def number(self, sql):
        return int(self.rows(sql)[0][0])

    def work(self, how="work", **options):
        p = subprocess.Popen([self.vo, how, json.dumps({**FAST, **options})], cwd=self.d, stdout=subprocess.PIPE,
                             stderr=open(os.path.join(self.d, "log"), "a"), text=True, start_new_session=True)
        self.running.append(p)
        return p

    def log(self):
        return open(os.path.join(self.d, "log")).read()

    def end(self):
        for p in self.running:
            kill_all(p)
        self.running = []
        open(os.path.join(self.d, "log"), "w").close()

    def until(self, sql, wanted, seconds=20):
        end = time.time() + seconds
        while time.time() < end:
            if self.number(sql) == wanted:
                return True
            time.sleep(0.05)
        return False


def kill_all(p):
    """The program and its workers, at once, as a machine that stops."""
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    p.wait()


def psql(sql):
    subprocess.run(["docker", "exec", "-i", CONTAINER, "psql", "-qU", "vo", "vo"], input=sql, text=True, check=True, capture_output=True)


LEFT = "select count(*) from jobs"


def group_transactions(a):
    a("transactions")
    case("transactions/only the committed job is there", a.rows("select payload from jobs") == [["saved"]],
         a.rows("select payload from jobs"))
    a.work()
    case("transactions/it runs", a.until(LEFT, 0) and a.rows("select payload, attempt from runs") == [["saved", "1"]], a.rows("select * from runs"))


def group_once(a):
    a("add", "work", "w", 1000, 0)
    a.work(at_once=4)
    a.work(at_once=4)
    case("once/1000 jobs end", a.until(LEFT, 0, 60), a.log()[-500:])
    case("once/each ran once", a.rows("select count(*), count(distinct payload), max(attempt) from runs") == [["1000", "1000", "1"]],
         a.rows("select count(*), count(distinct payload), max(attempt) from runs"))


def group_retry(a):
    a("add", "twice", "t", 1, 0)
    a.work(attempts=5, base_ms=1500, max_ms=60000, lease_ms=30000)
    case("retry/it succeeds", a.until(LEFT, 0, 30), a.log()[-500:])
    at = [int(r[0]) for r in a.rows("select at_ms from starts order by attempt")]
    case("retry/three attempts", len(at) == 3, at)
    case("retry/the waits grow", len(at) == 3 and 1500 <= at[1] - at[0] < 2900 and 3000 <= at[2] - at[1] < 4400, [y - x for x, y in zip(at, at[1:])])


def group_failed(a):
    a("add", "nope", "n", 2, 0)
    a.work()
    case("failed/kept", a.until("select count(*) from jobs where failed_ms is not null", 2), a.log()[-500:])
    got = [json.loads(line) for line in a("failed").splitlines()]
    case("failed/listed", sorted((f["payload"], f["attempts"], f["error"]) for f in got) ==
         [("n0", 3, "no such kind: nope"), ("n1", 3, "no such kind: nope")], got)
    case("failed/not run again", a.number("select count(*) from starts") == 6)
    a.end()
    case("failed/retry", a("retry", got[0]["id"]) == "true\n" and a("retry", got[0]["id"]) == "false\n" and a("retry", 999) == "false\n")
    case("failed/drop", a("drop", got[1]["id"]) == "true\n" and a("drop", got[1]["id"]) == "false\n" and a("drop", got[0]["id"]) == "false\n")
    case("failed/due again from the start", a.rows("select attempts, failed_ms from jobs") == [["0", "null"]], a.rows("select * from jobs"))
    a.work()
    case("failed/three attempts more", a.until("select count(*) from starts", 9), a.number("select count(*) from starts"))


def group_odd(a):
    """An error text the database would refuse, and a long one."""
    a("add", "odd", "o", 1, 0)
    a("add", "nul", "n", 1, 0)
    a("add", "work", "w", 1, 0)
    a.work()
    case("odd/kept", a.until("select count(*) from jobs where failed_ms is not null", 2), a.log()[-500:])
    errors = {j["kind"]: j["error"] for j in map(json.loads, a("failed").splitlines())}
    case("odd/a short one", errors.get("nul") == "ab", errors.get("nul"))
    got = errors["odd"]
    case("odd/without the NUL, cut", got.startswith("abxxx") and 1990 < len(got) <= 2000, (len(got), got[:20]))
    case("odd/the queue goes on", a.until("select count(*) from runs", 1))


def group_steps(a):
    """start, step and stop, in a loop of the program's own."""
    a("add", "slow", "s", 3, 0)
    a("add", "very slow", "v", 1, 0)
    a("add", "twice", "t", 1, 0)
    p = a.work("steps", at_once=2, lease_ms=1500, attempts=3)
    case("steps/all end", a.until("select count(*) from jobs where failed_ms is null", 0), a.log()[-500:])
    case("steps/each once", a.rows("select payload from runs order by payload") == [["s0"], ["s1"], ["s2"], ["t0"]], a.rows("select * from runs"))
    case("steps/too slow is given up", "it took longer than 1500 ms" in a("failed"), a("failed"))
    p.terminate()
    case("steps/ends", p.communicate(timeout=10)[0] == "ended\n" and p.returncode == 0)


def group_crash(a):
    a("add", "crash", "c", 1, 0)
    a("add", "work", "w", 3, 0)
    p = a.work()
    case("crash/counts as an attempt", a.until("select count(*) from jobs where failed_ms is not null", 1), a.log()[-500:])
    got = json.loads(a("failed"))
    case("crash/its reason, without the trace", "R0003" in got["error"] and "\n" not in got["error"] and "trace" not in got["error"], got)
    case("crash/the others run, and the program lives", a.number("select count(*) from runs") == 3 and p.poll() is None)


def group_lease(a):
    a("add", "very slow", "v", 1, 0)
    a("add", "work", "w", 1, 0)
    a.work(lease_ms=700, attempts=2)
    case("lease/an attempt that is too long is ended", a.until("select count(*) from jobs where failed_ms is not null", 1), a.log()[-500:])
    case("lease/its reason", "it took longer than 700 ms" in a("failed"), a("failed"))
    case("lease/the next job runs", a.until("select count(*) from runs", 1))


def group_killed(a):
    a("add", "slow", "s", 1, 0)
    p = a.work()
    case("killed/started", a.until("select count(*) from starts", 1))
    kill_all(p)
    a.work()
    case("killed/done after the lease", a.until(LEFT, 0), a.log()[-500:])
    at = [int(r[0]) for r in a.rows("select at_ms from starts order by attempt")]
    case("killed/not before it", len(at) == 2 and at[1] - at[0] > 1800, at)
    # killed in each of its attempts
    a.reset()
    a("add", "very slow", "v", 1, 0)
    for n in (1, 2, 3):
        p = a.work(lease_ms=1000)
        case(f"killed/attempt {n}", a.until("select count(*) from starts", n))
        kill_all(p)
    a.work(lease_ms=1000)
    case("killed/given up after the last", a.until("select count(*) from jobs where failed_ms is not null", 1), a.log()[-500:])
    case("killed/its reason", "ended during its last attempt" in a("failed") and a.number("select count(*) from starts") == 3, a("failed"))


def group_each_step(a):
    """Killed at each step from the claim to the end, the process on the other side frozen so that it stays there (FR-002)."""
    def seats(p):
        return [int(x) for x in subprocess.run(["pgrep", "-P", str(p.pid)], capture_output=True, text=True).stdout.split()]

    def claimed(p):
        for pid in seats(p):
            os.kill(pid, signal.SIGSTOP)
        a("add", "work", "c", 1, 0)
        case("step/claimed", a.until("select count(*) from jobs where attempts = 1", 1))
        time.sleep(0.2)
        case("step/not started", a.number("select count(*) from starts") == 0)

    def started(p):
        a("add", "slow", "c", 1, 0)
        case("step/started", a.until("select count(*) from starts", 1) and a.number("select count(*) from runs") == 0)

    def performed(p):
        a("add", "slow", "c", 1, 0)
        a.until("select count(*) from starts", 1)
        os.kill(p.pid, signal.SIGSTOP)
        case("step/performed, not noted", a.until("select count(*) from runs", 1) and a.number(LEFT) == 1)
        time.sleep(0.2)

    for step, runs in ((claimed, 1), (started, 1), (performed, 2)):
        a.reset()
        p = a.work(lease_ms=1500)
        time.sleep(0.5)
        step(p)
        kill_all(p)
        case(f"step/{step.__name__}: still there", a.number(LEFT) == 1)
        p = a.work(lease_ms=1500)
        case(f"step/{step.__name__}: done in the end", a.until(LEFT, 0), a.log()[-500:])
        got = a.number("select count(*) from runs")
        case(f"step/{step.__name__}: performed {runs} time(s)", got == runs, got)
        kill_all(p)


def group_stop(a):
    for sig in (signal.SIGTERM, signal.SIGINT):
        a.reset()
        a("add", "slow", "s", 3, 0)
        p = a.work()
        a.until("select count(*) from starts", 1)
        if sig == signal.SIGINT:
            os.killpg(p.pid, sig)  # as a terminal's Ctrl-C: every process
        else:
            p.send_signal(sig)
        t = time.time()
        try:
            out, _ = p.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            out = "still running"
        case(f"stop/{sig.name} ends it between jobs", p.poll() == 0 and out.startswith("ended"), (p.poll(), out, a.log()[-300:]))
        case(f"stop/{sig.name} the job is finished and noted", a.rows("select count(*) from runs") == [["1"]] and a.number(LEFT) == 2,
             (a.rows("select * from runs"), a.rows("select * from jobs")))
        case(f"stop/{sig.name} soon", time.time() - t < 2, time.time() - t)
    p = a.work()
    case("stop/the rest runs later", a.until(LEFT, 0))
    p.terminate()
    out, _ = p.communicate(timeout=10)
    case("metrics/runs and waiting", 'jobs_runs_total{kind="slow",result="ok"} 2' in out and "jobs_waiting" in out and "jobs_oldest_due_ms" in out, out)


def group_later(a):
    due = int(time.time() * 1000) + 2500
    a("add", "work", "later", 1, due)
    a("add", "work", "now", 1, 0)
    a.work()
    case("later/both run", a.until(LEFT, 0))
    at = dict((r[0], int(r[1])) for r in a.rows("select payload, at_ms from runs"))
    case("later/not before its time", at["now0"] < due - 1000 and due <= at["later0"] < due + 1500, (at, due))


def group_wake(a):
    a.work()
    time.sleep(2)
    waits = []
    for i in range(5):
        t = int(time.time() * 1000)
        a("add", "work", f"w{i}-", 1, 0)
        a.until("select count(*) from runs", i + 1)
        waits.append(a.number("select max(at_ms) from runs") - t)
        time.sleep(0.37)
    case("wake/a new job starts", max(waits) < (400 if a.postgres else 1400), waits)


def group_away(a):
    """The database is gone for a while, with a job running."""
    a("add", "slow", "s", 4, 0)
    p = a.work(lease_ms=10000)
    a.until("select count(*) from starts", 1)
    if a.postgres:
        subprocess.run(["docker", "restart", "-t", "1", CONTAINER], check=True, capture_output=True)
        wait_for_postgres()
    else:
        import sqlite3
        c = sqlite3.connect(os.path.join(a.d, "jobs.db"), isolation_level=None)
        c.execute("begin immediate")
        time.sleep(7)  # more than the 5 s a statement waits
        c.execute("commit")
        c.close()
    case("away/all jobs end", a.until(LEFT, 0, 40), (a.rows("select * from jobs"), a.log()[-600:]))
    case("away/the program lives", p.poll() is None, a.log()[-600:])
    case("away/nothing given up", a.number("select count(distinct payload) from runs") == 4)


def group_options(a):
    for wrong in ({"at_once": 0}, {"at_once": 61}, {"lease_ms": 0}, {"attempts": 0}, {"base_ms": 0}, {"max_ms": 50}):
        p = a.work(**wrong)
        p.communicate(timeout=10)
        case(f"options/{wrong} refused", p.returncode == 1 and "at_once 1 to 60" in a.log(), (p.returncode, a.log()))


def group_rate(a):
    for at_once in (1, 4):
        a.reset()
        a("add", "empty", "e", 2000, 0)
        t = time.time()
        a.work(at_once=at_once, lease_ms=60000)
        a.until(LEFT, 0, 60)
        rate = 2000 / (time.time() - t)
        print(f"rate: {rate:.0f} jobs a second, {at_once} at once", flush=True)
        case(f"rate/200 a second, {at_once} at once (SC-004)", rate >= 200, rate)


def group_kills(a, kills=30):
    """SC-003: kills at random moments, while jobs are added. None is lost: each added job ran, or waits, or failed."""
    rng = random.Random(int(os.environ.get("SEED", "1")))
    added = 0
    workers = [a.work(lease_ms=600, attempts=1000, at_once=2, base_ms=10, max_ms=50) for _ in range(2)]
    for n in range(kills):
        a("add", "work", f"k{n}-", 10, 0)
        added += 10
        time.sleep(rng.random() * 0.25)
        i = rng.randrange(2)
        if rng.random() < 0.5:
            kill_all(workers[i])  # all of its processes
        else:
            os.kill(workers[i].pid, signal.SIGKILL)  # the program: its workers end with it
            workers[i].wait()
        a.running.remove(workers[i])
        workers[i] = a.work(lease_ms=600, attempts=1000, at_once=2, base_ms=10, max_ms=50)
        if n % 100 == 99:
            print(f"kills: {n + 1}", flush=True)
    case("kills/the queue empties", a.until(LEFT, 0, 120), a.rows("select * from jobs limit 5"))
    ran, attempts = a.number("select count(distinct payload) from runs"), a.number("select count(*) from runs")
    case(f"kills/none is lost ({kills} kills, SC-003)", ran == added, (ran, added))
    print(f"kills: {kills}, {added} jobs, all run: {ran == added}, {attempts - ran} run again", flush=True)


def wait_for_postgres():
    for _ in range(100):
        r = subprocess.run(["docker", "exec", CONTAINER, "psql", "-h", "127.0.0.1", "-U", "vo", "-c", "select 1", "vo"],
                           capture_output=True, env={**os.environ, "PGPASSWORD": "secret"})
        if r.returncode == 0:
            return
        time.sleep(0.2)
    raise SystemExit("jobs: PostgreSQL did not start")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--postgres", action="store_true")
    p.add_argument("--group", action="append")
    p.add_argument("--kills", type=int, default=30)
    o = p.parse_args()
    groups = {n[6:]: f for n, f in globals().items() if n.startswith("group_")}
    same = subprocess.run([sys.executable, os.path.join(ROOT, "tests", "queue_of.py"), "--check"], capture_output=True, text=True)
    case("one queue.vo for both", same.returncode == 0, same.stdout)
    if o.postgres:
        subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True)
        subprocess.run(["docker", "run", "-d", "--name", CONTAINER, "-e", "POSTGRES_PASSWORD=secret", "-e", "POSTGRES_USER=vo", "-e",
                        "POSTGRES_DB=vo", "-p", "127.0.0.1:54331:5432", "postgres:17.10"], check=True, capture_output=True)
        wait_for_postgres()
    d = tempfile.mkdtemp(prefix="vo-jobs-")
    a = App(os.path.join(d, "app"), o.postgres)
    try:
        for name in o.group or groups:
            a.reset()
            groups[name](a, o.kills) if name == "kills" else groups[name](a)
    finally:
        a.end()
        shutil.rmtree(d)
        if o.postgres:
            subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True)
    print(f"jobs on {'PostgreSQL' if o.postgres else 'SQLite'}: {cases} cases, {failures} failures")
    sys.exit(failures > 0)


if __name__ == "__main__":
    main()
