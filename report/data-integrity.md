# Data integrity and execution evidence

Availability and data integrity are evaluated separately. A failed request during a worker outage does not by itself establish data loss. Conversely, an HTTP 200 response is insufficient to establish that the returned results are correct. Both designs are checked against the same declared corpus and independent reference answers.

## Method

For each design and fault scenario, the observer records three phase-labelled captures with `scripts/reconcile.py`: before the fault, during the fault and after recovery. Each capture records the expected document IDs, the header and body SHA-256 values and the server-side checksum verification flag, task state/attempt/owner, search response hashes and IDs, index versions, and index cardinality. Design A must reach zero publication lag after recovery; Design B must expose the expected number of visible books. The final index versions are compared within each design, not across the two designs. In the presence of concurrent ingestion, early query results may legitimately change, so the complete-corpus oracle is enforced after convergence; stable queries can be verified throughout the run. Continuous query recording from issue #7 provides separate availability evidence.

The reconciliation distinguishes observed missing documents, temporary inaccessibility, inconsistent checksums, repeated IDs in a search response, stale index versions and inconclusive reads. Replicated copies are not logical duplicates. A task may be retried under at-least-once execution: the attempt number and owner are compared across captures and correlated with the claim, lease expiry and completion events in worker logs. A missing document after recovery is investigated against the remaining disk copies before classifying it as permanent loss.

`scripts/node-task-matrix.py` derives execution evidence from structured worker logs. Every participating worker is identified by its physical node ID and worker ID. For crawl and index, the matrix requires a completion event and task ID; for search it requires a completed query and request ID. Each cell points to a source file and line. Supporting components (Consul, nginx and the corpus mirror) are listed separately. Startup and registration events do not prove execution of any application role.

## Results — to be completed using laboratory evidence

Use `results/integrity/README.md` to assemble the run table. Insert actual run IDs, physical node loss counts, the number of runs without observed interruption, the number of runs without observed data loss, and any failed or inconclusive checks for A and B. Cite the corresponding raw logs, reconciliation files, node-by-task matrices and issue #7 continuous query traces. Do not report the unit tests or local-mode measurements as lab results.

## Limits

The captures are not atomic and the integrity checks are limited to the declared manifest, sampled document/metadata endpoints and selected query results. The keyed API does not expose every physical replica or every posting. A final successful comparison supports no observed loss under the tested conditions; it is not proof of durability for arbitrary simultaneous failures. Availability between individual snapshot reads is assessed using the continuous query trace, which itself samples client-visible behaviour rather than proving absolute continuity.
