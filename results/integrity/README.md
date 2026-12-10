# Laboratory integrity evidence (issue #9)

Store one directory per actual experiment run, with the same run ID as the chaos evidence (or an explicit mapping). Do not commit credentials, private configuration or invented results. Local/synthetic checks must be labelled as such.

Suggested run contents:

- `before.json`, `during.json`, `after.json` (read-only snapshots)
- `reconciliation.json` (comparison)
- `node-task-matrix.csv`, `node-task-matrix.summary.json` (execution evidence)
- `logs/<node>/<worker>.log` or a link to the immutable raw logs under `results/chaos/`
- `setup.md`: actual topology, commit, faulted roles/nodes, backup count, safe baseline, actual start/end/restore times, reference corpus and query scope, observation limitations, links to chaos traces

Fill the following table only after real runs. A process kill is not a physical node loss. `No observed interruption` requires coverage of all phases and no failed query attempt; `No observed data loss` requires final integrity verification. Mark incomplete evidence as inconclusive.

| Design | Run ID | Scenario | Concurrent physical node losses | No observed interruption | No observed data loss | Evidence links |
|---|---|---|---:|---|---|---|

Aggregate by design and loss count only after filling the table:

| Design | Concurrent node losses | Runs | No observed interruption | No observed data loss | Inconclusive |
|---|---:|---:|---:|---:|---:|

No laboratory measurements are included in this template.
