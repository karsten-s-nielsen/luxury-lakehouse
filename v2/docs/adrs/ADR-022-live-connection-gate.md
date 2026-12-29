# ADR-022: The live-connection gate

## Status

Accepted (2026-12-28). The spec `docs/specs/2026-12-28-v2-live-connection-gate-design.md` and its plan
`docs/plans/2026-12-28-v2-live-connection-gate-plan.md`, both A/B-reviewed and owner-approved. The owner chose the
design on 2026-12-28 ("Live-connection check") and answered six points of spec §9: P1, P3, P4 and P5 with the
approval of the spec, and P6 (the lines of the opt-in mode) and P7 (the limits of the static rule) during the
implementation.

## Context

- A test, a fixture or product code that keeps a DuckDB connection alive after its work is a defect. The connection
  holds file handles and memory for the rest of the run, and it keeps the catalog and the objects around it alive.
- No result showed that defect. On 2026-12-23 one was found only because a person read the last lines of a macOS
  log. Two cases of a `parametrize` list shared one exception object, and its traceback held a frame with a catalog.
- The only sign was a notice that DuckDB 2.0.0 writes when the process ends (`nanobind: leaked ...`). That notice
  cannot carry a check (spec §3, R2 to R5):
  - It comes after pytest has chosen its exit code.
  - On Windows the default capture of pytest loses it.
  - It prints only when something pins the object to the end of the process. A connection in a module global, in
    a class attribute or in a reference cycle prints nothing. The shape of 2026-12-23 printed on the Mac only by
    an accident of one other test, and it prints nothing on Windows and on Linux.
  - duckdb-python 2.0.1 removes the notice from release builds.

## Decision

1. **The rule.** When a v2 test session ends, no object of the type `duckdb.DuckDBPyConnection` is alive in the
   pytest process. "Alive" means that `gc.get_objects()` still gives the object after a full `gc.collect()`. A
   cursor counts. A closed connection that something still references counts. The rule is "alive" and not "open":
   no cheap test tells an open connection from a closed one, and an object that is alive keeps its catalog alive.
2. **The gate.** A pytest plugin in `tests/support/connectiongate.py` checks the rule in `pytest_sessionfinish`,
   after each fixture is torn down. `tests/conftest.py` registers it, so each tier gets it with no change of its
   command: CI, the Mac tier, the HF tiers, a developer run. The gate adds no wrapper around `duckdb.connect` and
   changes no object of DuckDB. It finds a connection by one collection and one pass over the objects of the
   collector, with a test on `type(obj)`. Before the collection it ends a freeze of the collector
   (`gc.unfreeze()`): after `gc.freeze()` the collector gives neither a frozen connection nor a frozen holder.
3. **When it is evaluated.** Only when the exit status of the session is 0. A session that is red already is not
   evaluated, and the gate's line says so: a failed test keeps its frames alive through its traceback, and those are
   no defect. Before it collects, the gate removes `sys.last_exc`, `sys.last_value`, `sys.last_traceback` and
   `sys.last_type`, as pytest does before each test.
4. **The result.** The gate writes one line on standard output, after the last line of pytest. A reader finds it as
   the last line that starts with `live-connection gate:`. It has four forms: `ok` with the count of scans and their
   time; `FAILED` with the count of live connections, and exit status 1; `not evaluated` with the exit status of
   the session; `ERROR` with the type of an error inside the gate, and exit status 3. An error inside the gate is
   never a green result.
5. **The report.** With a live connection the gate writes the section `live DuckDB connections` in the terminal
   summary. For each of the first 10 connections it prints the chain of holders up to each root of the first level
   that has one. A root is a module global, a class attribute, a local of a frame that still runs, or an object that
   only native code holds. The report prints names only: types, modules, attributes, source paths, line numbers,
   functions, threads and tests. It prints no value, no `repr` and no message of an exception, because the CI logs
   are public. The walk has limits (1,000 levels, 60 s) and says when it stopped at one. For a connection with no
   root before the limit it prints no root: it prints the nearest objects that it found above the connection.
6. **The opt-in mode.** With `--trace-live-connections` the gate also scans before the first test and after each
   test, and the report says where each connection was alive for the first time: before the first test (so no
   test made it), after a named test, or not after the last test (so it came later). The mode is for a chain that
   ends "held from native code", where no walk can name the test. It is off by default: it adds one scan for each
   test.
7. **No allowlist and no switch.** The gate has no list of permitted holders and no option that turns it off. A
   session that blocks the plugin by its name (`-p no:lakehouse-connection-gate`) ends with a usage error.
8. **A holder is removed where it is.** A holder in test code is fixed in test code: a fixture empties what it
   filled, a fixture closes what it opened, a test does not share an object that holds a traceback. When product
   code or a library keeps the connection, the work stops and the owner decides (spec D8).
9. **The import of `pathspec`.** `pathspec` keeps the error of an optional import that fails, in a module global.
   dbt brings `pathspec` and imports it inside a function. So the traceback of that error held the call stack of
   the first test of a process that started dbt, with each connection in its locals, and which test that was
   depended on the selection and on the order. The registration of the gate imports `pathspec` before the first
   test, so the stack of that error is the start of the session and holds no connection. The owner chose this
   place (spec §9 P3): no product file changes. `pathspec` gets no pin (spec §9 P5): it stays a transitive package
   and dbt decides its version. If dbt drops it, the import fails at the start of the session, loudly. This line is
   a list of one name; each new name needs the same proof (a test that is red without the line).
10. **The default connection.** The functions of the `duckdb` module other than `connect` use one connection that
    the module keeps for the process, and `duckdb.connect(":default:")` gives a handle to that connection. The gate
    cannot see it. `tests/unit/test_duckdb_default_connection.py` fails on these ways to it in the source of v2:
    a call or a read of such a function, an import of one, the module object as a value (`d = duckdb`,
    `getattr(duckdb, name)`), the module through another module of v2 (`from holder import duckdb`,
    `holder.duckdb`, a second name of the module), and the text `:default:` in any file and in any case of its
    letters. The rule reads names and does not follow objects. So it also refuses a lower-case name of the module
    that is no function (`duckdb.typing`), and a name or an attribute `duckdb` that is another object.

**The limits of the rule.** The gate does not count these (spec G1, N2):

- The default connection of the `duckdb` module while no Python code holds a handle to it. Decision 10 refuses
  the ways to it that it lists. A rule that reads the source cannot see these: a library that uses it, the module
  taken by a text at run time (`importlib`, `sys.modules`, `getattr(holder, "duckdb")`), a function of the module
  that a text names, and the name `:default:` built from parts at run time. The owner accepted three of these
  limits on 2026-12-29 (spec §9 P7): the library, the module fetched by its name at run time (`importlib`,
  `sys.modules`), and the name built from parts. His question did not name the other two: the module taken from
  another module by a text (`getattr(holder, "duckdb")`), and a function of the module that a text names. He sees
  both in the question for the commit.
- A native result (an Arrow reader) that lives longer than its connection.
- A connection in a child process that a test starts. It ends with that process (spec §9 P4).

**Rejected designs.**

- **A scan of the test log for the notice line.** The four facts of the Context stand against it: the Windows
  runner could never fail, the defect of 2026-12-23 would pass on two of three operating systems, and the check
  would stop at the next DuckDB version.
- **A hard check after each test.** It costs one scan for each test: 0.2 to 0.6 s at tier size, so 12 to 35 minutes
  more for a full default tier (inferred from the scan time, not measured). And a fixture of module or session
  scope holds its connection between its tests by design (`tests/e2e/test_dbt_handoff.py`, the fixture `views`), so
  such a check needs a list of permitted holders, which decision 7 forbids. The scan after each test stays as the
  opt-in mode of decision 6, where it reports and does not fail a test.

## Consequences

- A session whose tests pass can end with exit status 1. The gate's line and its section say why, and name the
  holder.
- A new test or fixture that opens a connection must close and drop it by the end of the session. A list on a class
  or a module that collects objects with a connection must be emptied by the fixture that fills it.
- v2 code opens each connection with `duckdb.connect`. It does not pass the `duckdb` module object as a value, and
  it does not write the text `:default:`, also not for another purpose.
- A test that calls `gc.freeze()` gets the collector back with no frozen object after a scan: at the end of the
  session, and with the opt-in mode after each test.
- One scan at the end of each session: under 1 s at tier size by the probes, with a limit of 5 s (spec §5.4). The
  `ok` line prints the measured time.
- The suite no longer shows the habit of `pathspec`; the product keeps it. No harm from it is known: the run of the
  product is one command-line process that ends after the run (spec R15, inferred, not measured).
- The tiers that this cycle did not run under the gate (live, heavy, bench, install and the two HF tiers, 99 tests)
  get the gate at their next run. An old holder there shows then as exit status 1 with passing tests (spec §9 P1).
- The gate depends on CPython's collector (`gc.get_objects`, `gc.get_referrers`) and on the frames of
  `sys._current_frames()`. A new Python version needs the gate's own tests green before the suite moves to it.
