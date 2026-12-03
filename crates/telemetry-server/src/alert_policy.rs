use crate::read_config_file;
use serde::Deserialize;
use server_errors::sqlite::{FailureRatePolicy, ReleaseRegressionPolicy, SpanThresholdPolicy};
use std::collections::BTreeMap;
use std::env;

#[derive(Default)]
pub struct ApplicationRules {
    pub failure_rate: Option<FailureRatePolicy>,
    pub release_regression: Option<ReleaseRegressionPolicy>,
    pub span_threshold: Option<SpanThresholdPolicy>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RuleConfig {
    failure_rate: Option<FailureRate>,
    release_regression: Option<Regression>,
    span_threshold: Option<Span>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FailureRate {
    action: String,
    window_ms: u64,
    min_samples: u32,
    failure_bps: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Regression {
    action: String,
    platform: String,
    baseline: String,
    current: String,
    window_ms: u64,
    min_samples_per_release: u32,
    increase_bps: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Span {
    name: String,
    window_ms: u64,
    min_samples: u32,
    duration_threshold_ms: u64,
}

pub type Rules = BTreeMap<String, ApplicationRules>;

pub fn load(app_ids: &[String]) -> Result<Rules, Box<dyn std::error::Error>> {
    if env::var_os("TELEMETRY_ALERT_POLICIES_FILE").is_none() {
        return Ok(BTreeMap::new());
    }
    let body = read_config_file("TELEMETRY_ALERT_POLICIES_FILE", 2 * 1024 * 1024)?;
    let input: BTreeMap<String, RuleConfig> = serde_json::from_str(&body)?;
    input
        .into_iter()
        .map(|(app, config)| {
            if !app_ids.contains(&app) {
                return Err("alert policy refers to an unconfigured app".into());
            }
            let failure_rate = config
                .failure_rate
                .map(|rule| {
                    FailureRatePolicy::new(
                        &rule.action,
                        rule.window_ms,
                        rule.min_samples,
                        rule.failure_bps,
                    )
                })
                .transpose()?;
            let release_regression = config
                .release_regression
                .map(|rule| {
                    ReleaseRegressionPolicy::new(
                        &rule.action,
                        &rule.platform,
                        &rule.baseline,
                        &rule.current,
                        rule.window_ms,
                        rule.min_samples_per_release,
                        rule.increase_bps,
                    )
                })
                .transpose()?;
            let span_threshold = if let Some(rule) = config.span_threshold {
                let duration = rule
                    .duration_threshold_ms
                    .checked_mul(1_000_000)
                    .ok_or("span duration threshold exceeds the supported range")?;
                Some(SpanThresholdPolicy::new(
                    &rule.name,
                    rule.window_ms,
                    rule.min_samples,
                    duration,
                )?)
            } else {
                None
            };
            Ok((
                app,
                ApplicationRules {
                    failure_rate,
                    release_regression,
                    span_threshold,
                },
            ))
        })
        .collect()
}
