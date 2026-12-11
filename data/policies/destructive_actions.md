# Destructive actions policy
Deleting records is a destructive action. Agents must not delete records without human approval. A delete with a risk score of 70 or more is blocked. All deletions are logged and the log is protected by a hash chain so tampering is detectable.
