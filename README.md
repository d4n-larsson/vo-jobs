# vo-jobs

Background jobs for [vo](https://github.com/d4n-larsson/volang) programs, kept in a table of the program's own database, SQLite or
PostgreSQL: letters to send, pages to fetch, reports to build. A job is added in the same transaction as what it belongs
to, so the letter is sent only if the order was saved. It outlives a restart, and is tried again when it fails.

**A job runs at least once, not exactly once.** A program that is killed after it did the work, but before it noted that, does
the work again when it is back. So `perform` must stand being called twice for one job: use `job.id` as the other
side's idempotency key, or look first whether the work is done.

## Add it

There is one package for each database. Both have the module `jobs.queue`, with the same functions and rules.

```text
vo package main.vo jobs https://github.com/d4n-larsson/vo-jobs#sqlite
vo package main.vo jobs https://github.com/d4n-larsson/vo-jobs#postgres
```

The second also brings [vo-postgres](https://github.com/d4n-larsson/vo-postgres). Use vo 0.47.0 or later: with an older one, Ctrl-C and
`systemctl stop` end a running job instead of waiting for it, and it runs again later.

Copy `jobs.sql` of the package into the program's migrations, under its next number (`migrations/shop/0002_jobs.sql`). The
package never changes the schema by itself.

## Use it

```vo
import jobs.queue;
import std.http;
import std.migrations;
import std.sqlite;
import std.web;

effects Storage = file.read("data/"), file.write("data/");

fn open() -> result[sqlite.Database[uses Storage]] uses Storage {
    let db = try sqlite.open("data/shop.db");
    let _ = try sqlite.query(db, sqlite.sql("pragma journal_mode = wal"), new list[sqlite.Value]);
    let _ = try sqlite.migrate(db, migrations.named("shop"));
    return ok(db);
}

record Order {
    email: str;
}

record NewOrder {
    body: Order;
}

# The order and its letter are saved together, or neither is.
fn order[D: effects](db: sqlite.Database[uses D], input: NewOrder) -> result[http.Response] uses clock, D {
    try sqlite.atomically(db, fn() {
        let _ = try sqlite.exec(db, sqlite.sql("insert into orders (email) values (?)"), [sqlite.Value.text(input.body.email)]);
        return queue.add(db, "letter", input.body.email, 0);
    });
    return ok(web.no_content());
}

# Does one job. An err is a failed attempt.
fn perform[D: effects](db: sqlite.Database[uses D], job: queue.Job) -> result[void] uses console {
    match job.kind {
        case "letter" {
            print("a letter to " + job.payload);
            return ok();
        }
        else {
            return err("no such kind of job: " + job.kind);
        }
    }
}

fn main() -> result[void] uses console, serve, clock, log, Storage {
    let app: web.App[sqlite.Database[uses Storage], uses clock, Storage] = web.web_app([web.on_post("/orders", order)]);
    let setup = http.with_teardown(open, fn(db) {
        sqlite.close(db);
        return ok();
    });
    return web.serve_app_background("8080", 4, setup, app, fn(db) => queue.run(open, queue.defaults(), perform));
}
```

`run` returns when the program is told to stop, once the jobs it is doing have ended. A server waits for that only with a teardown,
as above, and for `--drain` seconds (30); otherwise it ends the job, which runs again later. A program of its own can call `run`
in `main`.

`run` starts a process for each running job, and only the program itself or a server's background function may do that. If that one
has a loop already, such as one that waits for PostgreSQL's notifications, let the loop drive the queue:

```vo
let q = try queue.start(open, queue.defaults(), perform);
while not http.stopping() {
    # never waits; at least once a second, since jobs start and end only here
    try queue.step(q);
    time.sleep(100);
}
try queue.stop(q);
```

On PostgreSQL, `listen vo_jobs` tells such a loop of new jobs.

## How it behaves

`queue.defaults()` gives the options; `set` the ones that differ.

| Option | Default | |
| --- | --- | --- |
| `lease_ms` | 60,000 | The most time for one attempt. It is ended then, and counts as failed |
| `attempts` | 10 | After so many, the job is kept as failed |
| `base_ms`, `max_ms` | 2,000 and 3,600,000 | The wait after a failed attempt: `base_ms`, doubled each time, up to `max_ms` |
| `at_once` | 1 | How many jobs run at a time, 1 to 60 |

- `add(db, kind, payload, due_ms)` takes when the job is due, in ms since 1970, or 0 for now. For something every night, let the job
  add the next one.
- Each running job has a process and a database connection of its own, and `perform` gets that connection. So a runtime error in
  a job, or one that hangs, does not stop the others. Count `at_once + 1` connections for each program that calls `run`.
- When the program is told to stop, a wait in `perform` (`time.sleep`, or for another server) may end at once with an err. That is a
  failed attempt like any other, and is tried again.
- Each round of finished jobs is one transaction, but each job claims a row and deletes it. That makes some hundred jobs a second.
  Work that comes faster belongs in a table of its own that one process reads in batches.
- Several programs, or servers, may call `run` on the same table. A job is claimed for `lease_ms` before it starts, so two never have
  it at the same time, unless a machine's clock jumps.
- A job whose program died is due again when its lease has passed, and that attempt counts.
- A new job starts at once on PostgreSQL (`LISTEN`), and within a second on SQLite.
- While the database is away, `run` logs it and tries every second.
- Jobs that succeed are deleted. `failed(db, most)` lists those that were given up, with the last error; `retry_failed(db, id)` makes
  one due again, and `drop_failed(db, id)` deletes it.
- `queue_metrics()` goes into `metrics.metrics_text`: `jobs_runs_total` by kind and result, `jobs_waiting`, `jobs_failed`, and
  `jobs_oldest_due_ms`, which is the one to raise an alarm on.
- **Payloads lie in the table as text**, and in its backups. Seal a secret first (`crypto.seal`), or store only an id.

There are no priorities, schedules or jobs that wait for other jobs.

## Tests

```text
VO=/path/to/vo python3 tests/jobs.py
VO=/path/to/vo POSTGRES=/path/to/vo-postgres/src python3 tests/jobs.py --postgres
```

The second starts a `postgres:17.10` container on port 54331 and removes it afterwards. `--group kills --kills 1000` ends the
workers at a thousand random moments and checks that no job is lost.

`sqlite/queue.vo` is the source of `postgres/queue.vo`: change the first and run `python3 tests/queue_of.py`.
