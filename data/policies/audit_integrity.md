# Audit integrity policy
Each agent has its own hash chain. Every event stores the hash of the previous event and its own SHA-256 hash over its key fields. Nightly verification recomputes every hash. Any mismatch is a security incident and the first broken sequence number must be reported to the governance team.
