# Documentation Index
## Autonomous Schema Drift & ETL Migration Engine

> Start with the [project README](../README.md). Then `setup/setup.md` to run it locally, or
> `architecture/guide.md` to change it.

---

## Structure

```
docs/
├── architecture/
│   └── guide.md                    ← Architecture and contributor guide
│
├── extended-features/
│   ├── plan.md                     ← Design of the gateway, queue, resilience and read extensions
│   └── cli-spec.md                 ← The `driftengine` command line: commands, output, exit codes
│
├── testing/
│   ├── testing-plan.md             ← First testing plan (historical); how to run the tests today
│   ├── scenario-tests.md           ← 7 live scenario test definitions
│   ├── stress-test-plan.md         ← 50-payload SaaS stress test plan
│   └── stress-test-results.md      ← Results: integration scenarios and stress test
│
├── setup/
│   └── setup.md                    ← Local setup, Docker Compose, env vars
│
├── operations/
│   ├── demo.md                     ← Live demo guide — scenarios and payloads
│   ├── demo-ready.md               ← Demo readiness checklist
│   ├── dashboard.md                ← Dashboard frontend documentation
│   └── dependency-reduction.md     ← Why the local embedding fallback was removed
│
└── README.md                       ← This file
```

---

## Quick Reference

| File | When to read |
|---|---|
| [`setup/setup.md`](setup/setup.md) | First-time setup |
| [`architecture/guide.md`](architecture/guide.md) | Before changing code: node contracts, GraphState, safety invariants |
| [`extended-features/cli-spec.md`](extended-features/cli-spec.md) | Using or changing the CLI |
| [`extended-features/plan.md`](extended-features/plan.md) | Why the extensions are built the way they are |
| [`testing/scenario-tests.md`](testing/scenario-tests.md) | Running live scenario tests |
| [`testing/stress-test-plan.md`](testing/stress-test-plan.md) | Running the full 50-payload stress test |
| [`testing/stress-test-results.md`](testing/stress-test-results.md) | What the last run showed, and what was never run |
| [`testing/testing-plan.md`](testing/testing-plan.md) | How the first tests were planned |
| [`operations/demo.md`](operations/demo.md) | Trying the system by hand |
| [`operations/demo-ready.md`](operations/demo-ready.md) | Checklist before a demo |
| [`operations/dashboard.md`](operations/dashboard.md) | Working on the dashboard |
| [`operations/dependency-reduction.md`](operations/dependency-reduction.md) | The embedding dependency decision |
