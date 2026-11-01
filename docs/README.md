# Documentation Index
## Autonomous Schema Drift & ETL Migration Engine

> All project documentation is organised here. Start with `architecture/agent-guide.md`
> if you are an agent. Start with `setup/setup.md` if you are setting up locally.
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
│   └── design-review.md            ← External architecture review of the plan
│
├── testing/
│   ├── testing-plan.md             ← Unit and integration testing plan
│   ├── scenario-tests.md           ← 7 live scenario test definitions
│   └── stress-test-plan.md         ← 50-payload SaaS stress test plan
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
| `HANDOFF.md` (project root) | Before starting any task — current state, last completed work, next task |

### For Developers
| File | When to read |
|---|---|
| `setup/setup.md` | First-time setup |
| `testing/scenario-tests.md` | Running live scenario tests |
| `testing/stress-test-plan.md` | Running the full 50-payload stress test |
| `operations/demo.md` | Preparing a stakeholder demo |

### For Architecture Review
| File | When to read |
|---|---|
| `extended-features/plan.md` | Advanced system design extension scope |
| `extended-features/design-review.md` | Critical review of the extension plan — gaps, conflicts, recommendations |

---

## Root-Level Files (Not in docs/)

These two files intentionally stay at the project root:

| File | Reason |
|---|---|
| `README.md` | Standard project entry point — GitHub/GitLab renders it on the repo homepage |
| `HANDOFF.md` | Agent handoff log — agents are instructed to read it from the root; moving it would break cross-session agent context |
