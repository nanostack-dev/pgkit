# Architectural decisions

The code is the source of truth. Each record here is a dated snapshot of a plan Alexis agreed before the work. It explains why; it stays as written after its change merges. When a record and the code disagree, the code wins.

| Record | Decision | Status |
| --- | --- | --- |
| [0001](0001-code-first-durable-workflows.md) | Code-first durable workflows replace the DAG workflow package | Accepted |
| [0002](0002-react-admin-ui.md) | Rebuild the embedded admin UI in React | Accepted |

For a new consequential choice, create `NNNN-<decision>.md` with status, context, decision, alternatives and consequences. Preserve numbers and add a superseding record when a decision is reversed. Use technical documentation for current behavior and the issue or PR for temporary investigation notes.
