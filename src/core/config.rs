use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// --- Runtime Config (Used by Worker) ---
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriverConfig {
    pub gateways: Vec<GatewayConfig>,
    pub global_limits: GlobalLimits,
    pub groups: Vec<GroupConfig>, // Re-added
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupConfig {
    pub id: String,
    pub scan_rate_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayConfig {
    pub id: String,
    pub ip: String,
    pub port: u16,
    pub devices: Vec<DeviceConfig>,
    pub limits: GatewayLimits, // Per-gateway limits
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceConfig {
    pub mid: u8,
    pub blocks: Vec<BlockConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockConfig {
    pub id: String,
    pub fc: u8,
    pub start_address: u16,
    pub quantity: u16,
    pub group_id: String, // "slow", "fast", "health"
    pub parser: String,   // helper to know how to parse later
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalLimits {
    pub max_consecutive_errors: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayLimits {
    pub min_gap_ms: u64,
    pub request_timeout_ms: u64,
    pub connect_timeout_ms: u64,
}

impl Default for GatewayLimits {
    fn default() -> Self {
        Self {
            min_gap_ms: 250,
            request_timeout_ms: 2000,
            connect_timeout_ms: 5000,
        }
    }
}

// --- User Config (Parsed from TOML) ---
#[derive(Debug, Deserialize)]
pub struct UserConfig {
    pub gateways: Vec<UserGateway>,
    pub blocks: Vec<UserBlock>,
    pub groups: Vec<UserGroup>, // Define rules for groups
    pub limits: UserLimits,
    pub quality: UserQuality,
    #[serde(default)]
    pub database: UserDatabasePaths,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UserDatabasePaths {
    #[serde(default = "default_live_db_path")]
    pub live_path: String,
    #[serde(default = "default_historical_db_path")]
    pub historical_path: String,
}

impl Default for UserDatabasePaths {
    fn default() -> Self {
        Self {
            live_path: default_live_db_path(),
            historical_path: default_historical_db_path(),
        }
    }
}

fn default_live_db_path() -> String {
    r"C:\Users\lfcmn\OneDrive\Desktop\Projects\Scada\girasol-dashboard\data\pv_14ps_live.db".to_string()
}

fn default_historical_db_path() -> String {
    r"C:\Users\lfcmn\OneDrive\Desktop\Projects\Scada\girasol-dashboard\data\pv_historical.db".to_string()
}

#[derive(Debug, Clone)]
pub struct ResolvedDatabasePaths {
    pub live: String,
    pub historical: String,
}

#[derive(Debug, Deserialize)]
pub struct UserGateway {
    pub name: String,
    pub ip: String,
    pub port: u16,
    pub limits: Option<UserLimits>, // Optional override
}

#[derive(Debug, Deserialize)]
pub struct UserBlock {
    pub id: String,
    pub fc: u8,
    pub addr: u16,
    pub qty: u16,
    pub parser: String,
}

#[derive(Debug, Deserialize)]
pub struct UserLimits {
    pub min_gap_ms: u64,
    pub request_timeout_s: u64,
    pub connect_timeout_s: u64,
}

#[derive(Debug, Deserialize)]
pub struct UserQuality {
    pub failure_trip_n: u32,
}

#[derive(Debug, Deserialize)]
pub struct UserGroup {
    pub name: String,
    pub blocks: Vec<String>,
    pub scan_rate_s: u64,
    #[allow(dead_code)]
    pub priority: u8,
    pub devices: UserDeviceRange,
    pub target_prefix: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UserDeviceRange {
    pub start: u8,
    pub end: u8,
}

impl UserConfig {
    pub fn resolved_database_paths(&self) -> ResolvedDatabasePaths {
        ResolvedDatabasePaths {
            live: std::env::var("SCADA_LIVE_DB_PATH")
                .unwrap_or_else(|_| self.database.live_path.clone()),
            historical: std::env::var("SCADA_HISTORICAL_DB_PATH")
                .unwrap_or_else(|_| self.database.historical_path.clone()),
        }
    }

    pub fn to_runtime(self) -> DriverConfig {
        // Parse limits
        let limits = GatewayLimits {
            min_gap_ms: self.limits.min_gap_ms,
            connect_timeout_ms: self.limits.connect_timeout_s * 1000,
            request_timeout_ms: self.limits.request_timeout_s * 1000,
        };

        let global_limits = GlobalLimits {
            max_consecutive_errors: self.quality.failure_trip_n,
        };

        let mut gateways_runtime = Vec::new();

        // Iterate gateways from config (consuming self.gateways is fine, but we need blocks/groups too)
        // Self is consumed. We can use self.groups/blocks.

        // Map: BlockID -> (BlockDef, GroupName)
        // We need to know which group a block belongs to based on the group definitions
        // But UserGroup says "these blocks belong to me".
        // A block ID could technically belong to multiple groups? Ideally not for now.
        // Let's build a map: BlockID -> GroupID
        // But wait, the same Block "SCB_MAIN" might be in "slow_group" for devices 1-10
        // and "fast_group" for devices 11-20?
        // The current config structure allows UserGroups to define which blocks they scan and for which devices.

        // This is complex. Let's iterate Gateways -> Devices -> Blocks
        // For a given Gateway and Device(MID):
        //   Which groups apply? (UserGroup.devices range)
        //   For each applying group, add its blocks to this device.

        for ug in self.gateways {
            let mut device_map: HashMap<u8, Vec<BlockConfig>> = HashMap::new();

            for group in &self.groups {
                // Filtrar por prefijo si la configuración lo requiere
                // Esto evita que los Inversores intenten leer a las Meteos y viceversa
                if let Some(prefix) = &group.target_prefix {
                    if !ug.name.starts_with(prefix) {
                        continue; // Este grupo no aplica a esta Gateway
                    }
                }

                for mid in group.devices.start..=group.devices.end {
                    let blocks_for_device = device_map.entry(mid).or_default();

                    for block_ref in &group.blocks {
                        if let Some(block_def) = self.blocks.iter().find(|b| b.id == *block_ref) {
                            blocks_for_device.push(BlockConfig {
                                id: block_def.id.clone(),
                                fc: block_def.fc,
                                start_address: block_def.addr,
                                quantity: block_def.qty,
                                group_id: group.name.clone(),
                                parser: block_def.parser.clone(),
                            });
                        }
                    }
                }
            }

            let mut devices = Vec::new();
            for (mid, blocks) in device_map {
                devices.push(DeviceConfig { mid, blocks });
            }

            // Determine limits for this gateway
            let gw_limits = if let Some(l) = &ug.limits {
                GatewayLimits {
                    min_gap_ms: l.min_gap_ms,
                    connect_timeout_ms: l.connect_timeout_s * 1000,
                    request_timeout_ms: l.request_timeout_s * 1000,
                }
            } else {
                limits.clone()
            };

            gateways_runtime.push(GatewayConfig {
                id: ug.name,
                ip: ug.ip,
                port: ug.port,
                devices,
                limits: gw_limits,
            });
        }

        let mut groups_runtime = Vec::new();
        for g in &self.groups {
            groups_runtime.push(GroupConfig {
                id: g.name.clone(),
                scan_rate_ms: g.scan_rate_s * 1000,
            });
        }

        DriverConfig {
            gateways: gateways_runtime,
            global_limits,
            groups: groups_runtime,
        }
    }
}
