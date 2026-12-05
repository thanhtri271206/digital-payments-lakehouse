# Evidence Convention

Text evidence that belongs with the repository may be grouped as:
`docs/evidence/P1.1/YYYY-MM-DD-short-topic.md`.
Store bulky/ephemeral artifacts under ignored `.tmp/` or `data/` and identify the
reproduction command and retention policy; never assume ignored artifacts ship with a clone.

Use the [evidence template](../../.agents/templates/evidence.md).
Record the actual timestamp, command, working directory, runtime/version, input/run ID,
expected result, observed result, exit code, pass/fail/skip counts and limitations.
A test that did not start is NOT_RUN or BLOCKED; nonzero exits are not passes.
Mocks, document checks and historical records are different evidence classes.

Redact credentials, PII, raw model prompts containing private data and unrelated local
information. Prefer short relevant excerpts plus artifact references over whole logs.
Do not create fake audit rows or screenshots to imply a policy was exercised.

A phase's acceptance evidence must be reproducible; link it from the phase, roadmap
and session record. Do not replace earlier failed attempts with only the final success.
