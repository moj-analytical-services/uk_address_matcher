---
name: profile-performance
description: "Measure and diagnose runtime, peak RSS, spill or DuckDB query regressions in address cleaning, preparation or matching."
---

# Profile performance

Define the operation the user cares about. Separate canonical preparation,
cleaning, matching and end-to-end costs. Use
[benchmark-experiment](../benchmark-experiment/SKILL.md) for comparable runs.
Check existing stage diagnostics and benchmarking/utils/timing.py first.

1. Record revisions, dataset, rows, machine, thread and memory limits, cache
   state, run mode, profile and chunking. Fix these across runs. Check matched
   properties and decisions for changes before claiming an equivalent speed-up.
2. For new measurements use fresh processes for peak RSS. Alternate baseline
   and change under the same warm-up policy. Materialise the same output.
   Report repetitions, median and range. A single run cannot establish noise.
3. Find the stage with the largest absolute increase. Inspect its actual DuckDB
   plan on a safe local replay. EXPLAIN ANALYZE executes the query, so use it
   only for read-only work. Look for row multiplication, repeated scans, wide
   projections, sorts and spill. Separate process RSS from DuckDB memory and
   temporary disk use. Keep profiling overhead out of comparison timings.
4. Test one explanation at a time. Changing chunk boundaries can alter
   contextual decisions. Recheck accuracy if the workload changes.

Return a short table of baseline, change and delta with units, followed by
the strongest evidence and one next experiment. Mark missing metrics as
unmeasured. Keep plans, data and generated reports local.
