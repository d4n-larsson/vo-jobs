#!/usr/bin/env python3
"""queue.vo is one text for both databases: postgres/queue.vo is sqlite/queue.vo with the client's name changed, and
report.vo a copy.
Writes it, or with --check says whether it is up to date."""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
source = open(os.path.join(ROOT, "sqlite", "queue.vo")).read()
wanted = source.replace("import std.sqlite;\n", "").replace("import report;\n", "import postgres.client;\nimport report;\n", 1).replace("sqlite.", "client.")
# the server's clock is used, not the program's
wanted = wanted.replace("uses clock, D {", "uses D {").replace("uses clock, log, D {", "uses log, D {")
wanted = wanted.replace("uses clock, log, D, E {\n    if len(q.ended)", "uses log, D, E {\n    if len(q.ended)")
out = os.path.join(ROOT, "postgres", "queue.vo")
report = [os.path.join(ROOT, side, "report.vo") for side in ("sqlite", "postgres")]
if "--check" in sys.argv:
    same = open(out).read().split() == wanted.split()  # vo fmt may break lines elsewhere
    same = same and open(report[0]).read() == open(report[1]).read()
    print("queue_of: " + ("up to date" if same else "postgres/queue.vo differs: run tests/queue_of.py"))
    sys.exit(not same)
open(out, "w").write(wanted)
open(report[1], "w").write(open(report[0]).read())
