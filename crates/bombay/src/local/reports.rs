use crate::address::MailAddr;
use crate::termination::{TerminalReportDisposition, Termination, TerminationSelection};
use behavior_actors::ReportTerminalOutcome;
use core::mem;
use tokio::sync::oneshot;

impl LocalTerminalReports {
    pub(crate) const fn new(report: oneshot::Sender<Termination<MailAddr>>) -> Self {
        Self {
            selection: TerminationSelection::new(),
            report: Some(report),
        }
    }

    pub(crate) fn finish(&mut self, disposition: TerminalReportDisposition) {
        self.selection.finish(disposition);
    }

    pub(crate) fn report_outcome(&mut self, report: ReportTerminalOutcome<MailAddr>) {
        let outcome: Termination<MailAddr> = report.outcome;
        self.selection.select(outcome);
    }

    /// Acquire the original one-shot result outside terminal-report disposal.
    /// A refused outcome does not recreate the consumed sender.
    pub(crate) fn receive_retirement(
        &mut self,
        publication: &mut Option<Result<(), Termination<MailAddr>>>,
    ) {
        if publication.is_some() {
            return;
        }
        if matches!(self.selection, TerminationSelection::Selected(_)) && self.report.is_none() {
            return;
        }
        let outcome = match mem::replace(&mut self.selection, TerminationSelection::new()) {
            TerminationSelection::Selected(outcome) => outcome,
            unselected @ TerminationSelection::Unselected => {
                self.selection = unselected;
                drop(self.report.take());
                return;
            }
        };
        let report = self
            .report
            .take()
            .expect("the original selected report owns its sender");
        *publication = Some(report.send(outcome));
        if matches!(publication, Some(Err(_))) {
            unreachable!("the incarnation retirement owns the report receiver");
        }
    }

    /// Retirement is complete when the original selection and sender are gone.
    /// An acquired refusal remains in the outside publication result.
    pub(crate) fn retirement_complete(&self) -> bool {
        self.report.is_none() && !matches!(self.selection, TerminationSelection::Selected(_))
    }
}

pub(crate) struct LocalTerminalReports {
    selection: TerminationSelection<MailAddr>,
    report: Option<oneshot::Sender<Termination<MailAddr>>>,
}
