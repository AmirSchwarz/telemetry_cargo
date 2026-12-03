use super::DiagnosticSeverity;

const DEFAULT_INFO_EVERY: u32 = 10;
const DEFAULT_WARN_EVERY: u32 = 2;

/// Aggregate diagnostics available only to the caller of this SDK instance.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LocalDiagnosticCounts {
    pub trace: u64,
    pub debug: u64,
    pub info_sampled_out: u64,
    pub warn_sampled_out: u64,
}

pub(super) struct DiagnosticSampling {
    info: Every,
    warn: Every,
    pub(super) counts: LocalDiagnosticCounts,
}

impl Default for DiagnosticSampling {
    fn default() -> Self {
        Self {
            info: Every {
                period: DEFAULT_INFO_EVERY,
                phase: 0,
            },
            warn: Every {
                period: DEFAULT_WARN_EVERY,
                phase: 0,
            },
            counts: LocalDiagnosticCounts::default(),
        }
    }
}

impl DiagnosticSampling {
    pub(super) fn configure(&mut self, info_every: u32, warn_every: u32) {
        self.info.set_period(info_every);
        self.warn.set_period(warn_every);
    }

    pub(super) fn count_local(&mut self, severity: DiagnosticSeverity) {
        let count = match severity {
            DiagnosticSeverity::Trace => &mut self.counts.trace,
            DiagnosticSeverity::Debug => &mut self.counts.debug,
            DiagnosticSeverity::Info | DiagnosticSeverity::Warn => return,
        };
        *count = count.saturating_add(1);
    }

    pub(super) fn keep(&mut self, severity: DiagnosticSeverity) -> bool {
        let (decision, sampled_out) = match severity {
            DiagnosticSeverity::Info => (self.info.keep(), &mut self.counts.info_sampled_out),
            DiagnosticSeverity::Warn => (self.warn.keep(), &mut self.counts.warn_sampled_out),
            DiagnosticSeverity::Trace | DiagnosticSeverity::Debug => return false,
        };
        if !decision {
            *sampled_out = sampled_out.saturating_add(1);
        }
        decision
    }

    pub(super) fn reset(&mut self) {
        self.info.phase = 0;
        self.warn.phase = 0;
        self.counts = LocalDiagnosticCounts::default();
    }
}

struct Every {
    period: u32,
    phase: u32,
}

impl Every {
    fn set_period(&mut self, period: u32) {
        if self.period != period {
            self.period = period;
            self.phase = 0;
        }
    }

    fn keep(&mut self) -> bool {
        let keep = self.phase == 0;
        self.phase = (self.phase + 1) % self.period;
        keep
    }
}
