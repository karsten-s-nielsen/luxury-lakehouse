"""The compute delegation: a run gives its stale tracking matches to jobs and still computes locally whatever the
jobs do not give (delegation spec `docs/specs/2026-12-29-v2-compute-delegation-design.md`, ADR-023).

The coordinator is the run that holds the lease. It uses two ports (`ports.py`): a staging store for the inputs and
the results, and an executor that starts and reads jobs. The HF forms of both ports are in `hf.py`, the only module
of this package that calls HF. The worker (`worker.py`) is the program of a job, and it imports no module of the
coordinator's side.
"""
