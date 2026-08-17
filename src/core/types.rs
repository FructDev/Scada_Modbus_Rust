use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Quality {
    Good,
    Uncertain,
    Bad,
    Stale,
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct PointValue {
    pub value: f64,
    pub quality: Quality,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outcome {
    pub gateway_id: String,
    pub mid: u8,
    pub block_id: String,

    // SCADA timestamps
    pub ts_sample: u64, // When we received the response
    pub ts_store: u64,  // When we processed/stored it

    pub latency_ms: u64,
    pub quality: Quality,
    pub quality_reason: String, // "Timeout", "Ok", "SocketError", etc.

    pub raw_data: Option<Vec<u16>>, // The payload
}

#[derive(Debug, Clone)]
pub struct RequestJob {
    #[allow(dead_code)]
    pub gateway_id: String,
    pub mid: u8,
    pub block_id: String,
    pub fc: u8,
    pub addr: u16,
    pub len: u16,
}

/// Computes the logical `(inversor, scb)` given a physical gateway and MODBUS ID (`mid`).
/// By default, it assumes `inversor = 1` and `scb = mid`.
/// For "GWGIRASOLPS1", the mapping is non-sequential starting from ID 19.
pub fn get_logical_mapping(gateway: &str, mid: u8) -> (u8, u8) {
    if gateway == "GWGIRASOLPS1" || gateway == "PS1" {
        if mid >= 1 && mid <= 18 {
            return (1, mid);
        } else if mid >= 19 && mid <= 26 {
            return (2, mid - 8); // 19 -> 11 ... 26 -> 18
        } else if mid >= 27 && mid <= 36 {
            return (2, mid - 26); // 27 -> 1 ... 36 -> 10
        }
    }
    // Default fallback layout
    (1, mid)
}

#[cfg(test)]
mod tests {
    use super::get_logical_mapping;

    #[test]
    fn maps_ps1_physical_ids_to_confirmed_logical_layout() {
        assert_eq!(get_logical_mapping("PS1", 1), (1, 1));
        assert_eq!(get_logical_mapping("PS1", 18), (1, 18));
        assert_eq!(get_logical_mapping("PS1", 19), (2, 11));
        assert_eq!(get_logical_mapping("PS1", 26), (2, 18));
        assert_eq!(get_logical_mapping("PS1", 27), (2, 1));
        assert_eq!(get_logical_mapping("PS1", 36), (2, 10));
    }

    #[test]
    fn keeps_non_ps1_physical_mapping_for_dashboard_normalization() {
        assert_eq!(get_logical_mapping("PS2", 1), (1, 1));
        assert_eq!(get_logical_mapping("PS2", 18), (1, 18));
        assert_eq!(get_logical_mapping("PS2", 19), (1, 19));
        assert_eq!(get_logical_mapping("PS14", 36), (1, 36));
    }
}
