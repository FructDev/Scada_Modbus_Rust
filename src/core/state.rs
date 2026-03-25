use crate::core::types::{Outcome, Quality};
use serde::Serialize;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

#[derive(Debug, Clone, Serialize)]
pub struct DeviceState {
    pub last_quality: Quality,
    pub last_seen_ts: u64,
    pub latency_ms: u64,
    pub last_error: Option<String>,
    pub consecutive_failures: u32, // Debounce counter
                                   // We can store parsed values here map<string, value>
}

#[derive(Debug, Default)]
pub struct DriverCache {
    // Map<GatewayID, Map<Mid, DeviceState>>
    pub devices: HashMap<String, HashMap<u8, DeviceState>>,
}

impl DriverCache {
    pub fn update(&mut self, outcome: &Outcome) -> Quality {
        let gw_map = self
            .devices
            .entry(outcome.gateway_id.clone())
            .or_insert_with(HashMap::new);

        let entry = gw_map.entry(outcome.mid).or_insert_with(|| DeviceState {
            last_quality: Quality::Offline,
            last_seen_ts: 0,
            latency_ms: 0,
            last_error: None,
            consecutive_failures: 0,
        });

        // "3-Strike" Debounce Logic
        if outcome.quality == Quality::Good {
            // Success: Reset failures and update immediately
            entry.consecutive_failures = 0;
            entry.last_quality = Quality::Good;
            entry.last_seen_ts = outcome.ts_sample;
            entry.latency_ms = outcome.latency_ms;
            entry.last_error = None;
        } else {
            // Failure: Increment count
            entry.consecutive_failures += 1;
            entry.last_seen_ts = outcome.ts_sample; // Update TS even on error? Yes, we saw an attempt.

            // Only switch to BAD if threshold reached
            if entry.consecutive_failures >= 3 {
                entry.last_quality = outcome.quality;
                entry.last_error = Some(outcome.quality_reason.clone());
            } else {
                // Transient Error: Log internally but don't change 'last_quality' if it was Good
                // Maybe redundant to keep last_error? Let's update it for debugging but keep status Good.
                // Actually, if we want to hide it, we shouldn't change last_quality.
                // We CAN update latency or TS.
            }
        }

        entry.last_quality
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct GlobalContext {
    pub irradiance_wm2: f64,
    pub panel_temp_c: f64,
    pub curtailment_limit_mw: Option<f64>,
}

impl Default for GlobalContext {
    fn default() -> Self {
        Self {
            irradiance_wm2: 1000.0,
            panel_temp_c: 25.0,
            curtailment_limit_mw: None,
        }
    }
}

pub type SharedContext = Arc<RwLock<GlobalContext>>;

pub type SharedCache = Arc<RwLock<DriverCache>>;
