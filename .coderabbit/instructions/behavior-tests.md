---
id: behavior-tests
paths:
  - 'src/**/*.ts'
  - 'src/__tests__/fixtures/**/*.json'
  - 'scripts/**/*.ts'
  - 'config.yaml'
  - 'schema.graphql'
---

Check existing tests before reporting a gap. For a changed behavior, identify
a reachable regression and an assertion that would catch it. Follow the
compiled handler and fixture setup in CLAUDE.md. Check that the mock actually
delivers the event metadata the assertion depends on.

Tests should verify behavior and invariants. Accept exact values derived
from protocol math, fixtures, cutovers or documented decisions. Flag arbitrary
pins such as yesterday's date that can fail without a behavior change.
Avoid demanding tests of test helpers or inputs the schema rules out.
