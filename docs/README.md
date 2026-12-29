# Documentation Index
## Autonomous Schema Drift & ETL Migration Engine

> All project documentation is organised here. Start with `architecture/agent-guide.md`
> if you are a coding agent. Start with `setup/setup.md` if you are setting up locally.
> Start with `operations/demo.md` if you are preparing a demo.

---

## Structure

```
docs/
├── architecture/
│   └── agent-guide.md              ← Agent development guide (authoritative)
│
├── extended-features/
│   ├── plan.md                     ← Advanced system design extension plan
│   ├── design-review.md            ← External architecture review of the plan
│   ├── cli-spec.md                 ← The `driftengine` command line: commands, output, exit codes
│   ├── cli-agent.md                ← Build instructions for the CLI (done; historical)
│   ├── dashboard-spec.md           ← Dashboard redesign specification
│   └── dashboard-redesign-agent.md ← Build instructions for the redesign (done; historical)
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
│   └── dependency-reduction.md     ← Dependency reduction decisions
│
└── README.md                       ← This file
```

---

## Quick Reference

### For Agents
| File | When to read |
|---|---|
| `architecture/agent-guide.md` | Before touching any code — node contracts, GraphState, forbidden actions |

### For Developers
| File | When to read |
|---|---|
| `setup/setup.md` | First-time setup |
| `testing/scenario-tests.md` | Running live scenario tests |
| `extended-features/cli-spec.md` | Using or changing the CLI |
| `testing/stress-test-plan.md` | Running the full 50-payload stress test |
| `testing/stress-test-results.md` | What the last run showed, and what was never run |
| `operations/demo.md` | Preparing a stakeholder demo |

### For Architecture Review
| File | When to read |
|---|---|
| `extended-features/plan.md` | Advanced system design extension scope |
| `extended-features/design-review.md` | Critical review of the extension plan — gaps, conflicts, recommendations |

---

## Outside docs/

`README.md` at the project root is the entry point: architecture, API, tables, design
decisions. Session handoff notes are kept locally and are not part of the repository.
