-- The table of vo-jobs (jobs.queue). Copy this file into the program's own migrations, under its next number.
-- A job waits with due_ms, runs with due_ms as the end of its lease, and is kept with failed_ms once it is given up.
create table jobs (
    id integer primary key autoincrement,
    kind text not null,
    payload text not null,
    attempts integer not null default 0,
    due_ms integer not null,
    failed_ms integer,
    error text not null default ''
) strict;
create index jobs_due on jobs (due_ms, id) where failed_ms is null;
