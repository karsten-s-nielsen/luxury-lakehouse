# The look of a delegated run on the Ops pages, 2026-12-30 (delegation plan Task 13)

Evidence for the visual acceptance of the compute delegation cycle
(`v2/docs/specs/2026-12-29-v2-compute-delegation-design.md` D23 and §11). The owner's condition for the pages is:
the text for a job-computed match does not read as a fast local compute. The owner's visual acceptance is a gate of
plan Task 21. The owner accepted the pages on 2026-12-31.

## How the screenshots were made

- **The code**: the working tree of the branch `feat/v2-hf-compute-delegation` on `0905299f` (not committed), after
  the code of plan Task 13.
- **The lake**: a synthetic lake on the AI-PC. Every value in it is invented, and no real match is in it. It has four
  runs with no delegation, one for each of the days before the run of the pictures, and then one delegated run. The
  match times of the four runs are far below a real time, so the trend chart rises at the last run: that is no finding.
  In the delegated run the step `pitch_control+shape_graphs` had three matches: one came from a job, one was the first
  match of its job and the run computed it also (the comparison of the two), and one was computed by the run only. Two
  jobs ran for 240 seconds each.
- **The app**: the app of the tree on `127.0.0.1`, with a throwaway `test-user` account of that lake.
- **The browser**: headless Chrome (puppeteer 23.11.1) on the AI-PC. For each page and width: a window of that width
  and 1000 px high, the page opened, the steps, and a full-page screenshot. On Workflows the steps are: the sidebar
  selector Card set to "Pitch control", and the panel "What the columns show" opened. For the picture of the cards
  table they are: the selector Type set to "compute", and the table moved to its right end, because its cost columns
  are outside the box at the left end. The public page is opened with no sign-in.
- **The files**: PNG at the size of the screenshot, made smaller without loss. Each file was compared with its
  screenshot pixel by pixel.

## The files

| File | What it shows |
|---|---|
| `v2-workflows-1900.png`, `v2-workflows-768.png` | AI/ML Workflows: the stats bar, the cards table with the column help open, and the detail of the card Pitch control with its run table, its visit table and its Cost Transparency part |
| `v2-workflows-cards-1900.png` | The cards table of the compute cards at its right end: Workflow Duration, Entities, Cost (30d) and Avg/Run |
| `v2-monitoring-1900.png`, `v2-monitoring-768.png` | Monitoring: the spend line of the latest run, with its process part and its jobs part |
| `v2-runs-1900.png`, `v2-runs-768.png` | Runs: the spend line of the selected run |
| `v2-public-1900.png`, `v2-public-768.png` | The public page, with no sign-in: the same spend line |

## What the comparison with the texts of the plan found

- **The run table** has the column "From jobs": `1 of 3 matches` for the delegated run, `none` for each run before it.
  Its cost cell names the two parts: the process part and the jobs part.
- **The visit table** has the column "Computed in": `a job (3.3 min, AMD EPYC 7R13)` for the match from a job, `this
  run` for the other two. The match from a job has `in a job` for Build and Score, not a time of zero.
- **The times of the run** (First match, Median, 90th pct) and the distribution chart have the two matches that the run
  computed. The text above the chart says that a match from a job is not in it.
- **The cards table** gives the work time of the two delegated cards as `6.2 min (1 of 3 matches from jobs)`, and each
  of their two cost cells names the process part and the jobs part.
- **The cost figures** of the stats bar and of the Cost Transparency part name the jobs part. The stats bar gives one
  number, the sum, and the two parts under it.
- **The spend line** of Monitoring, Runs and the public page ends with `+ 0.0040 USD of jobs`: two jobs of 240 seconds
  at 0.03 USD for an hour.
- **At a window of 768 px** no page is wider than the window. The wide tables and the graph scroll in their frames, as
  before this cycle (`v2/docs/evidence/2026-11-28-ops-ui/README.md`).

One defect was found in a first set of screenshots, and fixed with a failing test first: the list "Slowest visits" gave
the match from a job with its check time and write time only (`160 ms`), which reads as a fast compute of the run. The
list has only the visits that the run computed now, and it says that a match from a job is not in it.
