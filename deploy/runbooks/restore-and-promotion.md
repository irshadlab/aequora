# Restore and authority promotion

1. Stop routing writes and fence the old database writer at the infrastructure and Aequora layers.
2. Restore or promote the candidate in isolation. Verify ledger, journal, timeline head, snapshots,
   migrations, registry, and business/audit state.
3. Prove whether every acknowledged commit exists on the candidate. If this cannot be proved,
   establish a new `AuthorityEpoch` before any synchronization resumes.
4. Publish the authority endpoint only after readiness passes. DNS or traffic-manager changes alone
   never grant authority.
5. Reconnect clients using their original `OperationId`s, monitor epoch mismatches and duplicate
   outcomes, and retain all promotion evidence in durable audit.

## PostgreSQL witnessed promotion

1. Provision the witness on a control-plane database outside the authority's backup and restore
   boundary. Run `epoch_witness::install` with its administrator pool. Use a separate read-only
   witness pool for runtime refreshes. For an existing authority without a witness entry, record
   the independently verified current epoch before authorizing promotion.
2. Stop old-writer traffic, prove the old database writer is physically fenced, and keep that
   fence in force. Record the candidate state, its continuity evidence, the current witness epoch,
   and the operator approval under a stable `OperationId`. Confirm the incumbent fence before
   the first same-epoch promotion on an authority without an earlier promotion receipt.
3. Use `epoch_witness::prepare_promotion` with that exact approval. It reserves the epoch or
   next same-epoch fence, then records the candidate's manifest in read-only verification.
   Retry an interrupted preparation with the original approval.
4. Verify the candidate's journal and ledger, governance, audit, snapshots, and pending side
   effects. Supply the results to `epoch_witness::activate_promotion` and retain the returned
   committed authority state. Retry ambiguous activation with the same transition,
   verification, and completion timestamp.
5. Refresh `PostgresEpochWitness` from the witness primary and bind its registry to the server
   controller loaded from the committed state. Check readiness before routing traffic. The
   runtime witness checks the epoch and can lag until refresh or expiry. Physical fencing remains
   required for both same-epoch and epoch-changing cutovers.

