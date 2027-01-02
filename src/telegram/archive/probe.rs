//! Test-only bounded typed witness. No payload, IDs, errors, or credentials.
use crate::telegram::delivery::DeliveryCertainty;
use std::cell::RefCell;
#[cfg(feature = "turso-ops")]
use std::future::Future;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteOutcome {
    Stored,
    Failed,
    Timeout,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Transition {
    Applied,
    Refused,
    Error,
}
impl<E> From<&Result<bool, E>> for Transition {
    fn from(result: &Result<bool, E>) -> Self {
        match result {
            Ok(true) => Self::Applied,
            Ok(false) => Self::Refused,
            Err(_) => Self::Error,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    ArchiveWrite {
        document: bool,
        elapsed_ms: u128,
        remaining_ms: u128,
        outcome: WriteOutcome,
    },
    ArchiveSkippedBudget {
        document: bool,
    },
    ArchiveUnverified,
    Fence {
        successful: bool,
        native: bool,
        confirmed: bool,
        remaining_ms: u128,
    },
    InjectDocumentDelay,
    DocumentEffect(DeliveryCertainty),
    DocumentAck {
        valid: bool,
        archived: bool,
    },
    DocumentResolve {
        certainty: DeliveryCertainty,
        transition: Transition,
    },
    FinalSave(Transition),
}
#[derive(Debug, Default)]
pub(crate) struct Trace {
    pub(crate) events: Vec<Event>,
    pub(crate) truncated: bool,
    delay_document: bool,
}
tokio::task_local! { static TRACE: RefCell<Trace>; }

pub(crate) fn record(event: Event) {
    let _ = TRACE.try_with(|trace| {
        let mut trace = trace.borrow_mut();
        if trace.events.len() < 64 {
            trace.events.push(event)
        } else {
            trace.truncated = true
        }
    });
}

/// Injection is opt-in and consumed once, only for a parsed document
/// confirmation, in the existing archive-write timeout. No deadline changes.
pub(super) fn take_document_delay(document: bool) -> bool {
    document
        && TRACE
            .try_with(|trace| {
                let mut trace = trace.borrow_mut();
                std::mem::take(&mut trace.delay_document)
            })
            .unwrap_or(false)
}

#[cfg(feature = "turso-ops")]
pub(crate) async fn collect<T>(delay_document: bool, work: impl Future<Output = T>) -> (T, Trace) {
    TRACE
        .scope(
            RefCell::new(Trace {
                delay_document,
                ..Default::default()
            }),
            async move {
                let result = work.await;
                let trace = TRACE.with(|trace| std::mem::take(&mut *trace.borrow_mut()));
                (result, trace)
            },
        )
        .await
}
