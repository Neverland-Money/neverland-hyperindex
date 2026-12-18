---
id: settlement
paths:
  - 'src/handlers/leaderboard*.ts'
  - 'src/handlers/lp*.ts'
  - 'src/handlers/shared.ts'
  - 'src/helpers/prefill.ts'
  - 'src/helpers/points.ts'
  - 'src/helpers/lpGrowthMath.ts'
  - 'src/helpers/constants.ts'
  - 'scripts/export-*.ts'
  - 'scripts/compare-leaderboard-parity.ts'
---

Use DEPLOYMENT.md and CLAUDE.md to compare a replay with historical prefill
against a full recomputation. Check the last covered event and first live
event for a skipped or repeated accrual. Trace the snapshot, its covered
Tides and the active LP pool at that boundary.

Preserving distributed scores can intentionally differ from recomputation.
Respect the accepted price approximation in ISSUES.md. For a finding, give
the boundary inputs and the affected user's incorrect points or state.
