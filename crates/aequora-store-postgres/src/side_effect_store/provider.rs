//! Dispatch and reconciliation of a typed intent under its projected job lease.

use super::{
    PostgresSideEffectStore, db_error, decode_execution, decode_intent, job_error, locked_intent,
    projected_job, write_execution,
};
use crate::job_store::{locked_lease, number};
use aequora_authority::{
    jobs::{FencedUpdate, JobState},
    side_effects::{
        AuthoritativeOperationSink, AuthoritativeResultOperation, ExternalOutcome,
        ExternalOutcomeKind, ProviderCapabilities, ProviderError, ReconciliationResult,
        RecoveryAction, SideEffectError, SideEffectExecution, SideEffectExecutionState,
        SideEffectIntent, SideEffectIntentId, SideEffectProvider, SideEffectStoreError,
        recovery_action,
    },
};
use aequora_types::TenantId;
use sqlx::Row;
use std::{
    future::{Future, poll_fn},
    task::Poll,
    time::{Duration, Instant},
};

/// Parameters supplied by the host's trusted provider routing and risk policy.
pub struct ProviderAttempt<'a> {
    pub tenant: TenantId,
    pub intent: SideEffectIntentId,
    /// Stable name for one provider account and idempotency namespace.
    pub provider_name: &'a str,
    pub timeout_ms: u64,
    pub high_risk: bool,
}

#[derive(Clone, Copy)]
enum ProviderAction {
    Dispatch,
    Lookup,
    Stop,
}

struct PreparedAttempt {
    intent: SideEffectIntent,
    execution: SideEffectExecution,
    action: ProviderAction,
    budget: Duration,
}

impl PostgresSideEffectStore {
    /// Submits the confirmed outcome through the application's authoritative operation sink.
    /// The sink uses the deterministic operation ID and applies its normal validation and replay.
    ///
    /// # Errors
    /// Rejects non-final or inconsistent evidence and propagates sink failures.
    pub async fn publish_provider_result(
        &self,
        tenant: TenantId,
        intent_id: SideEffectIntentId,
        sink: &(impl AuthoritativeOperationSink + ?Sized),
        build_command: impl FnOnce(&ExternalOutcome) -> (u32, Vec<u8>),
    ) -> Result<(), SideEffectStoreError> {
        sink.submit_result(
            self.provider_result(tenant, intent_id, build_command)
                .await?,
        )
        .await
    }

    pub(super) async fn provider_result(
        &self,
        tenant: TenantId,
        intent_id: SideEffectIntentId,
        build_command: impl FnOnce(&ExternalOutcome) -> (u32, Vec<u8>),
    ) -> Result<AuthoritativeResultOperation, SideEffectStoreError> {
        use aequora_authority::side_effects::SideEffectStore;
        let intent = self.load_intent(intent_id, tenant).await?;
        let record = self
            .execution(tenant, intent_id)
            .await?
            .ok_or(SideEffectStoreError::StateConflict)?;
        let outcome = record
            .last_outcome
            .filter(|outcome| {
                matches!(
                    (record.state, outcome.kind),
                    (
                        SideEffectExecutionState::Confirmed,
                        ExternalOutcomeKind::ConfirmedSuccess
                    ) | (
                        SideEffectExecutionState::Failed,
                        ExternalOutcomeKind::ConfirmedFailure
                    )
                )
            })
            .ok_or(SideEffectStoreError::StateConflict)?;
        let (operation_kind, payload) = build_command(&outcome);
        if operation_kind == 0 {
            return Err(SideEffectStoreError::Invalid(SideEffectError::ZeroIdentity));
        }
        Ok(AuthoritativeResultOperation {
            tenant_id: tenant,
            caused_by_operation_id: intent.operation_id,
            intent_id,
            correlation_id: intent.correlation_id,
            operation_kind,
            payload,
        })
    }

    /// Runs one bounded provider attempt under the exact projected job lease supplied through
    /// [`Self::with_worker_lease`]. Callers hold their provider bulkhead permit and settle the
    /// job from the returned durable state. Provider requests use the original immutable intent.
    /// The supplied delay must be a cancellation-safe monotonic timer.
    ///
    /// # Errors
    /// Returns an error for invalid routing or bounds, lost lease, or failed durable writes.
    /// A failure after provider invocation can leave an executing record for recovery.
    pub async fn run_provider<F: Future<Output = ()>>(
        &self,
        attempt: ProviderAttempt<'_>,
        provider: &(impl SideEffectProvider + ?Sized),
        delay: impl FnOnce(Duration) -> F,
    ) -> Result<SideEffectExecution, SideEffectStoreError> {
        let started = Instant::now();
        let worker = self
            .worker
            .filter(|worker| worker.expected_state == JobState::Running)
            .ok_or(SideEffectStoreError::StateConflict)?;
        if attempt.timeout_ms == 0
            || attempt.provider_name.is_empty()
            || attempt.provider_name.len() > 256
        {
            return Err(SideEffectStoreError::Invalid(
                SideEffectError::InvalidProvider,
            ));
        }
        let prepared = self
            .prepare_provider(&attempt, worker, provider.capabilities())
            .await?;
        if matches!(prepared.action, ProviderAction::Stop) {
            return Ok(prepared.execution);
        }
        let remaining = prepared.budget.saturating_sub(started.elapsed());
        let expected = prepared.execution.state;
        let outcome = call_provider(&prepared, provider, remaining, delay).await;
        let state = match outcome.kind {
            ExternalOutcomeKind::ConfirmedSuccess => SideEffectExecutionState::Confirmed,
            ExternalOutcomeKind::ConfirmedFailure => SideEffectExecutionState::Failed,
            ExternalOutcomeKind::RetryableFailure => SideEffectExecutionState::Retryable,
            ExternalOutcomeKind::Ambiguous => SideEffectExecutionState::Ambiguous,
        };
        let mut execution = prepared.execution;
        execution.state = state;
        if outcome.provider_reference.is_some() {
            execution
                .provider_reference
                .clone_from(&outcome.provider_reference);
        }
        execution.last_outcome = Some(outcome);
        self.finish_provider(attempt.tenant, worker, expected, execution)
            .await
    }

    async fn prepare_provider(
        &self,
        attempt: &ProviderAttempt<'_>,
        worker: FencedUpdate,
        capabilities: ProviderCapabilities,
    ) -> Result<PreparedAttempt, SideEffectStoreError> {
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let row = locked_intent(&mut tx, attempt.intent, attempt.tenant).await?;
        if projected_job(&row)? != Some(worker.job_id) {
            return Err(SideEffectStoreError::StateConflict);
        }
        let (job, lease, now) = locked_lease(&mut tx, worker).await.map_err(job_error)?;
        let intent = decode_intent(&row, attempt.intent, attempt.tenant)?;
        self.verify_job(&intent, &job.job)?;
        let fence = number(worker.fencing_token.get()).map_err(job_error)?;
        let previous_fence: Option<i64> = row.try_get("execution_fence").map_err(db_error)?;
        let mut execution =
            decode_execution(&row, attempt.intent)?.unwrap_or_else(|| SideEffectExecution {
                intent_id: attempt.intent,
                job_id: worker.job_id,
                provider: attempt.provider_name.to_owned(),
                state: SideEffectExecutionState::Pending,
                provider_reference: None,
                last_outcome: None,
                updated_at_unix_ms: now,
            });
        if execution.provider != attempt.provider_name {
            return Err(SideEffectStoreError::StateConflict);
        }
        let descriptor = self.jobs.descriptor(&job.job).map_err(job_error)?;
        let lookup_only: Option<sqlx::types::Uuid> =
            row.try_get("lookup_only_by").map_err(db_error)?;
        let previous_state = execution.state;
        let retry_after = execution
            .last_outcome
            .as_ref()
            .and_then(|outcome| outcome.retry_after_ms);
        let action = if lookup_only.is_some() {
            plan_lookup_only(&mut execution, capabilities, previous_fence, fence)?
        } else if previous_state == SideEffectExecutionState::Retryable
            && retry_after.is_some_and(|delay| {
                now < execution
                    .updated_at_unix_ms
                    .saturating_add(delay.min(descriptor.retry_policy.max_delay_ms))
            })
        {
            ProviderAction::Stop
        } else {
            plan_action(
                &intent,
                &mut execution,
                capabilities,
                attempt.high_risk,
                previous_fence,
                fence,
            )?
        };
        let deadline = if lookup_only.is_some() && matches!(action, ProviderAction::Lookup) {
            lease.expires_at_unix_ms
        } else {
            job.job
                .deadline_unix_ms
                .unwrap_or(u64::MAX)
                .min(lease.expires_at_unix_ms)
        };
        let budget = Duration::from_millis(
            deadline
                .saturating_sub(now)
                .min(attempt.timeout_ms)
                .min(descriptor.attempt_timeout_ms),
        );
        if !matches!(action, ProviderAction::Stop) && budget.is_zero() {
            return Err(SideEffectStoreError::StateConflict);
        }
        // A fence already recorded for this lease identifies an in-flight attempt.
        // Stop decisions can be replayed without replacing that fence.
        if !matches!(action, ProviderAction::Stop) || execution.state != previous_state {
            execution.updated_at_unix_ms = now;
            write_execution(&mut tx, attempt.tenant, &execution, fence).await?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(PreparedAttempt {
            intent,
            execution,
            action,
            budget,
        })
    }

    async fn finish_provider(
        &self,
        tenant: TenantId,
        worker: FencedUpdate,
        expected: SideEffectExecutionState,
        mut execution: SideEffectExecution,
    ) -> Result<SideEffectExecution, SideEffectStoreError> {
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let row = locked_intent(&mut tx, execution.intent_id, tenant).await?;
        let fence = number(worker.fencing_token.get()).map_err(job_error)?;
        let stored_fence: Option<i64> = row.try_get("execution_fence").map_err(db_error)?;
        let previous = decode_execution(&row, execution.intent_id)?
            .ok_or(SideEffectStoreError::StateConflict)?;
        if stored_fence != Some(fence)
            || previous.state != expected
            || previous.provider != execution.provider
        {
            return Err(SideEffectStoreError::StateConflict);
        }
        let (_, _, now) = locked_lease(&mut tx, worker).await.map_err(job_error)?;
        execution.updated_at_unix_ms = now;
        write_execution(&mut tx, tenant, &execution, fence).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(execution)
    }
}

fn plan_lookup_only(
    execution: &mut SideEffectExecution,
    capabilities: ProviderCapabilities,
    previous_fence: Option<i64>,
    fence: i64,
) -> Result<ProviderAction, SideEffectStoreError> {
    use SideEffectExecutionState::{Ambiguous, Confirmed, Executing, Failed, ManualReview};
    if matches!(execution.state, Confirmed | Failed) {
        return Ok(ProviderAction::Stop);
    }
    if previous_fence == Some(fence)
        || !matches!(execution.state, Ambiguous | Executing | ManualReview)
    {
        return Err(SideEffectStoreError::StateConflict);
    }
    if !capabilities.supports_lookup {
        return Err(SideEffectStoreError::Invalid(
            SideEffectError::UnsupportedRecoveryPolicy,
        ));
    }
    execution.state = Ambiguous;
    if execution.last_outcome.is_none() {
        execution.last_outcome = Some(ambiguous());
    }
    Ok(ProviderAction::Lookup)
}

fn plan_action(
    intent: &SideEffectIntent,
    execution: &mut SideEffectExecution,
    capabilities: ProviderCapabilities,
    high_risk: bool,
    previous_fence: Option<i64>,
    fence: i64,
) -> Result<ProviderAction, SideEffectStoreError> {
    use SideEffectExecutionState::{
        Ambiguous, Confirmed, Executing, Failed, ManualReview, Pending, Retryable,
    };
    if matches!(execution.state, Confirmed | Failed | ManualReview) {
        return Ok(ProviderAction::Stop);
    }
    if previous_fence == Some(fence) {
        return Err(SideEffectStoreError::StateConflict);
    }
    if high_risk {
        capabilities
            .certify_high_risk()
            .map_err(SideEffectStoreError::Invalid)?;
    }
    if matches!(execution.state, Pending | Retryable) {
        capabilities
            .supports_policy(intent.ambiguity_policy)
            .map_err(SideEffectStoreError::Invalid)?;
        execution.state = Executing;
        execution.last_outcome = None;
        return Ok(ProviderAction::Dispatch);
    }
    let legacy_execution = execution.state == Executing && previous_fence.is_none();
    execution.state = Ambiguous;
    if execution.last_outcome.is_none() {
        execution.last_outcome = Some(ambiguous());
    }
    match recovery_action(intent.ambiguity_policy, capabilities) {
        RecoveryAction::Reconcile => Ok(ProviderAction::Lookup),
        RecoveryAction::RetrySameKey if !legacy_execution => {
            execution.state = Executing;
            execution.last_outcome = None;
            Ok(ProviderAction::Dispatch)
        }
        RecoveryAction::ManualReview | RecoveryAction::RetrySameKey => {
            execution.state = ManualReview;
            Ok(ProviderAction::Stop)
        }
        RecoveryAction::StopWithoutRetry => Ok(ProviderAction::Stop),
    }
}

async fn call_provider<F: Future<Output = ()>>(
    prepared: &PreparedAttempt,
    provider: &(impl SideEffectProvider + ?Sized),
    remaining: Duration,
    delay: impl FnOnce(Duration) -> F,
) -> ExternalOutcome {
    // Round down to a bounded provider hint. The outer timer still governs the request.
    let timeout_ms = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX);
    if timeout_ms == 0 {
        return ambiguous();
    }
    let outcome = match prepared.action {
        ProviderAction::Dispatch => {
            match with_timeout(
                delay(remaining),
                provider.execute(&prepared.intent, timeout_ms),
            )
            .await
            {
                Some(Ok(outcome)) => outcome,
                Some(Err(ProviderError::Permanent { code })) => ExternalOutcome {
                    kind: ExternalOutcomeKind::ConfirmedFailure,
                    result_code: code,
                    ..ambiguous()
                },
                Some(Err(ProviderError::RateLimited { retry_after_ms })) => ExternalOutcome {
                    kind: ExternalOutcomeKind::RetryableFailure,
                    retry_after_ms,
                    ..ambiguous()
                },
                _ => ambiguous(),
            }
        }
        ProviderAction::Lookup => {
            let result = with_timeout(
                delay(remaining),
                provider.reconcile(
                    &prepared.intent.idempotency_key,
                    prepared.execution.provider_reference.as_deref(),
                    timeout_ms,
                ),
            )
            .await;
            match result {
                Some(Ok(ReconciliationResult::Confirmed(outcome)))
                    if matches!(
                        outcome.kind,
                        ExternalOutcomeKind::ConfirmedSuccess
                            | ExternalOutcomeKind::ConfirmedFailure
                    ) =>
                {
                    outcome
                }
                _ => ambiguous(),
            }
        }
        ProviderAction::Stop => ambiguous(),
    };
    if outcome.verify().is_ok() {
        outcome
    } else {
        ambiguous()
    }
}

fn ambiguous() -> ExternalOutcome {
    ExternalOutcome {
        kind: ExternalOutcomeKind::Ambiguous,
        provider_reference: None,
        retry_after_ms: None,
        result_code: 0,
    }
}

async fn with_timeout<T>(
    timer: impl Future<Output = ()>,
    work: impl Future<Output = T>,
) -> Option<T> {
    let mut timer = std::pin::pin!(timer);
    let mut work = std::pin::pin!(work);
    poll_fn(|cx| {
        if timer.as_mut().poll(cx).is_ready() {
            Poll::Ready(None)
        } else {
            work.as_mut().poll(cx).map(Some)
        }
    })
    .await
}
