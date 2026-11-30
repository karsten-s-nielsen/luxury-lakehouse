# The look of the Ops pages, 2026-11-28 (telemetry plan Task 37)

Evidence for the visual acceptance of Amendment 1 of the telemetry cycle
(`v2/docs/specs/2026-11-24-v2-sk-upgrade-calc-telemetry-design.md` §20). The bar is the UI template design
(`v2/docs/specs/2026-10-29-v2-ops-ui-template-design.md`, with its amendment of 2026-11-28) and the v1 look.

## How the screenshots were made

- **The code**: the staged code tree `0861d08cfe146420cff1b15d9894aa62b5fc05ee` (not committed; branch
  `feat/v2-sk-upgrade-calc-telemetry`). A first set, of the tree `f7e635bf`, showed four defects; a second set, of
  `4719baf4`, showed the fixes and a fifth defect, older than the cycle, and the cards table that the owner then
  decided on; a third set, of `c28ff03c`, showed those fixes. The files here are of the tree after the three rounds
  of the A/B implementation review (see below).
- **The lake**: a rehearsal lake that the code of the tree built on the Mac in its own folder
  (`/Volumes/Development/lakehouse/t37`, plain, with no encryption key): one run of the public modules on a small
  filter (StatsBomb matches 3869685 and 3857254, IDSSE J03WPY, SkillCorner 1899585, and the default of Wyscout). The
  Mac lake is encrypted, and a copy of it does not open at another path (the check of the roots; `relocate` refuses
  an encrypted lake), so the look did not use it (the ruling of Task 24). The rehearsal lake was removed after the
  look.
- **The app**: `python -m lakehouse.web` of the tree on the Mac (port 7861), with `LAKEHOUSE_LAKE_ROOT`,
  `LAKEHOUSE_RESTRICTED_ROOT` and `LAKEHOUSE_CONFIG_DIR` set to the rehearsal lake and a throwaway `test-user`
  account of that lake.
- **The browser**: headless Chrome 131 (puppeteer 23.11.1) on the AI-PC, through an SSH tunnel to the Mac. For each
  page and width: a window of that width and 1000 px high, the page opened, the steps, and a full-page screenshot.
  On Workflows the steps are: the sidebar selector Card set to "Pitch control" (the detail of a compute card) and
  the panel "What the columns show" opened. The public page is opened with no sign-in.
- **The v1 reference**: the page config of the v1 AI/ML Workflows page (`hf_taipy_app/src/pages/workflows.py`)
  through the v1 template (`page_template.build_page`) and the v1 stylesheet (`style_v2.css`), with stand-in values
  in the form of v1's, on the AI-PC. v1 draws three of its stat details and its graph in content frames, and those
  frames are empty in the stand-in. v1 has no detail view (its detail navigation is off).
- **The files**: PNG at the size of the screenshot, made smaller without loss (`optimize`; an alpha channel with
  no transparency dropped); each file was compared with its screenshot pixel by pixel.

## The files

| File | What it shows |
|---|---|
| `v2-workflows-1900.png`, `v2-workflows-768.png` | AI/ML Workflows: the stats bar, the graph, the timeline of the last run, the cards table with the column help open, and the detail of the card Pitch control in its nested sections |
| `v2-runs-1900.png`, `v2-runs-768.png` | Runs: the run history, the run detail (Steps, Layer dependencies) and the Logs section with its table |
| `v2-monitoring-1900.png`, `v2-monitoring-768.png` | Monitoring: the latest run, its spend, Steps and Layer dependencies |
| `v2-settings-1900.png`, `v2-settings-768.png` | Settings: Schedule, where the lake lives, retention and compute, the recent config changes |
| `v2-public-1900.png`, `v2-public-768.png` | The public page, with no sign-in |
| `v1-workflows-1900.png`, `v1-workflows-768.png` | The v1 AI/ML Workflows page, the reference |

## What the comparison found

The same as v1:

- The stats bar: a row of cards; each has an uppercase label with the help icon, a bold value and a muted detail.
- The table: the amber header row and the rows of two shades. The cards table has rows of one line, as v1 has (the
  owner's decision after the second set): its box shows nine of the 18 rows, and a row scrolls sideways in the box.
- The cell marks, after the fixes: a mark before the word, the word in the colour of its mark, both on one line, the
  word smaller and bolder than the other cells.

Different from v1, each for a reason:

- v2 has six stat cards and v1 five: the six of spec C9.1.
- The v1 header has a line that credits its graph library; v2 draws its graph itself (ADR-016).
- v2 has framed sections with a title and a line of explanation, and the detail of a card in nested sections (spec
  C9.2 and C9.6). v1 shows only its table in the stand-in.
- The column help is a panel that opens, closed when the page loads (spec C9.3).
- A type has a square, a state a dot and a freshness a ring (spec C9.4: the three kinds differ in shape). v1 has a
  shape for each type and a sign for each status (✓, ✗).
- The words are those of v2 (`ok`, `failed`, `6.8 min old, no limit set`), not the v1 words (`COMPLETED`, `Stale`).
- The time of a log line on the Runs page is the text of the log object: spec O9 exempts it.
- The cards table has 14 columns (spec C9.3) and v1 six, so its rows are wider than the box at 1900 px and scroll
  sideways in it. v1 has a pager of 20 rows; v2 has a box of 24rem (`TABLE_HEIGHT`) whose rows scroll inside it.
- At a window of 768 px the graph and the charts keep their size and scroll sideways in their frames: a frame is
  699 px wide, the graph is 1460 px and the timeline 900 px, and each frame scrolls (measured in Chrome: a scroll to
  400 px moves the graph by 400 px). A full-page screenshot shows no scroll bar, so the right part of each is cut in
  `v2-workflows-768.png`. Scaled to the frame, the words of the graph would be half their size.

The defects of the first set (tree `f7e635bf`), each fixed with a failing test first:

1. At a window of 768 px the Workflows page was 1374 px wide. The cause was one element: the list of the library
   versions of the card, one word of 1302 px in a code span. A word that does not fit on its line now breaks inside
   (`.taipy-text-markdown`, `overflow-wrap: anywhere`).
2. The word of a marked cell had the grey of the other cells, and a long freshness wrapped and left its mark alone
   on the line above it. The cell now has the v1 rules.
3. The cost note "no charge on the platform \`local\`" showed its two backticks. A service text is plain words now
   ("no charge for a local run").
4. On the Runs page the log table stood under the frame of the Logs section. It is inside the section now.

The second set (tree `4719baf4`), each fixed with a failing test first:

5. The Settings page never showed the status table of its schedule, and never filled its draft (the cron, on or
   off). This was older than the cycle. Taipy binds a state name in the module that writes it, and the page-less
   helper `ui/pages/schedule.py` wrote the four names; on a navigation its writes landed in the shell (four Taipy
   warnings in the log of the app). The page module writes them now. A scan of the modules with no page found the
   same fault in `ui/pages/filters.py` (two names of the Data sources page), fixed in the same way. The owner decided
   to fix both in this cycle.
6. The cards table showed about four of its 18 rows, because its 14 columns made rows of three or four lines. The
   owner decided for rows of one line (`Table.one_line`).

After the A/B implementation review (tree `8196e012`):

7. The "Last result" of the Settings schedule gave the raw exit code of the backend (`2`). It gives words now
   (`failed (exit 2)`), and the Schedule section says what each exit code means (the owner's decision).
8. The label "dbt models (silver feeds gold):" before the dbt table of Runs and Monitoring is the title of a nested
   section now (the owner's rule 1:B, for a label before a table).
9. A duration above zero that rounds to 0.0 ms shows as `below 0.1 ms` (a step of the run on Monitoring), as a cost
   that is not zero never shows as zero. The help of exit 2 on Settings says that the command could not run as given,
   and no longer claims that nothing was ingested.
