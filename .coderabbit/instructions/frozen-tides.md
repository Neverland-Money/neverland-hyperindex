---
id: frozen-tides
name: Frozen Tide data
paths:
  - 'data/**'
  - 'src/helpers/prefill.ts'
  - 'scripts/export-*.ts'
---

Drawn Tides were scored and paid from the files in `data/`. Follow DEPLOYMENT.md
(Extending prefill): existing Tide files stay unchanged and prefill only adds the
next drawn Tide. CHANGELOG.md and ISSUES.md record why paid values are kept rather
than recomputed.

Report a change that modifies, renames or deletes an existing Tide file, or that
changes `data/prefill-snapshot.json.gz` without adding the next Tide file in the
same pull request. In the prefill reader and export scripts, report a path that
would rewrite an existing Tide file or decode it differently, and name the Tide
whose restored values would change. Corrections belong in live state, not in
paid Tide data.
