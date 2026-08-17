use crate::core::types::Outcome;
use rusqlite::{params, Connection, Result};
use std::collections::HashMap;

pub struct Database {
    conn: Connection,
}

impl Database {
    pub fn new(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;

        // WAL mode for concurrency
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")?;

        // Create tables
        conn.execute(
            "CREATE TABLE IF NOT EXISTS scb_readings (
                id INTEGER PRIMARY KEY,
                gateway_id TEXT NOT NULL,
                mid INTEGER NOT NULL,
                block_id TEXT NOT NULL,
                ts_sample INTEGER NOT NULL,
                latency_ms INTEGER,
                quality TEXT NOT NULL,
                reason TEXT,
                value_json TEXT -- For now store parsed values as JSON or similar
            )",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS raw_blocks (
                id INTEGER PRIMARY KEY,
                gateway_id TEXT NOT NULL,
                mid INTEGER NOT NULL,
                block_id TEXT NOT NULL,
                ts_sample INTEGER NOT NULL,
                data_blob BLOB
            )",
            [],
        )?;

        // Index for speed
        conn.execute("CREATE INDEX IF NOT EXISTS idx_readings_dev ON scb_readings (gateway_id, mid, ts_sample)", [])?;

        // --- LEGACY SUPPORT ---
        // Tables required by the existing Node.js Frontend

        let strings_cols = (1..=18)
            .map(|i| format!("s{:02} REAL", i))
            .collect::<Vec<_>>()
            .join(", ");

        conn.execute(
            &format!(
                "CREATE TABLE IF NOT EXISTS lecturas_live (
                power_station TEXT NOT NULL,
                inversor INTEGER NOT NULL,
                scb INTEGER NOT NULL,
                modbus_id INTEGER NOT NULL,
                ts TEXT NOT NULL,
                temp_c REAL,
                vdc REAL,
                i_avg REAL,
                i_total REAL,
                zeros INTEGER,
                estado TEXT NOT NULL,
                {},
                fail_count INTEGER DEFAULT 0,
                last_error TEXT,
                PRIMARY KEY (power_station, inversor, scb)
            )",
                strings_cols
            ),
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS alarm_state (
                power_station TEXT NOT NULL,
                inversor INTEGER NOT NULL,
                scb INTEGER NOT NULL,
                modbus_id INTEGER NOT NULL,
                alarm_code TEXT NOT NULL,

                active INTEGER NOT NULL DEFAULT 0,
                severity INTEGER NOT NULL DEFAULT 1,

                first_seen_ts TEXT,
                last_seen_ts TEXT,
                active_since_ts TEXT,
                cleared_ts TEXT,

                true_streak INTEGER NOT NULL DEFAULT 0,
                false_streak INTEGER NOT NULL DEFAULT 0,

                message TEXT,
                last_value_json TEXT,

                ack INTEGER NOT NULL DEFAULT 0,
                ack_ts TEXT,

                PRIMARY KEY (power_station, inversor, scb, alarm_code)
            )",
            [],
        )?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS alarm_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                power_station TEXT NOT NULL,
                inversor INTEGER NOT NULL,
                scb INTEGER NOT NULL,
                modbus_id INTEGER NOT NULL,
                alarm_code TEXT NOT NULL,
                event_type TEXT NOT NULL,
                severity INTEGER NOT NULL,
                ts TEXT NOT NULL,
                message TEXT,
                value_json TEXT
            )",
            [],
        )?;

        // --- TRACKERS (seguidores solares) ---
        // Una fila por (PLC, tracker). Tabla nueva, aislada del resto.
        conn.execute(
            "CREATE TABLE IF NOT EXISTS tracker_readings (
                gateway TEXT NOT NULL,
                tracker_idx INTEGER NOT NULL,
                setpoint INTEGER,
                position INTEGER,
                manual_sp INTEGER,
                mode INTEGER,
                alarm_raw INTEGER,
                ts TEXT NOT NULL,
                PRIMARY KEY (gateway, tracker_idx)
            )",
            [],
        )?;

        // Señales de vida independientes del deadband analógico. No sustituyen lecturas ni estados;
        // permiten distinguir un dato estable de un driver o gateway que dejó de responder.
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS driver_heartbeat (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                started_at TEXT NOT NULL,
                last_seen_ts TEXT NOT NULL,
                process_id INTEGER NOT NULL,
                version TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS gateway_heartbeat (
                gateway_id TEXT PRIMARY KEY,
                last_attempt_ts TEXT NOT NULL,
                last_good_ts TEXT,
                last_quality TEXT NOT NULL,
                last_reason TEXT,
                last_latency_ms INTEGER,
                last_mid INTEGER,
                last_block_id TEXT
            );",
        )?;

        Ok(Self { conn })
    }

    pub fn start_driver_heartbeat(&self) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        self.conn.execute(
            "INSERT INTO driver_heartbeat (id, started_at, last_seen_ts, process_id, version)
             VALUES (1, ?1, ?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET
                started_at=excluded.started_at,
                last_seen_ts=excluded.last_seen_ts,
                process_id=excluded.process_id,
                version=excluded.version",
            params![now, std::process::id(), env!("CARGO_PKG_VERSION")],
        )?;
        Ok(())
    }

    pub fn flush_heartbeats(&mut self, latest: &HashMap<String, Outcome>) -> Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE driver_heartbeat SET last_seen_ts=?1, process_id=?2, version=?3 WHERE id=1",
            params![now, std::process::id(), env!("CARGO_PKG_VERSION")],
        )?;

        {
            let mut stmt = tx.prepare(
                "INSERT INTO gateway_heartbeat
                 (gateway_id, last_attempt_ts, last_good_ts, last_quality, last_reason,
                  last_latency_ms, last_mid, last_block_id)
                 VALUES (?1, ?2, CASE WHEN ?3 = 'Good' THEN ?2 ELSE NULL END, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(gateway_id) DO UPDATE SET
                    last_attempt_ts=excluded.last_attempt_ts,
                    last_good_ts=CASE
                        WHEN excluded.last_quality = 'Good' THEN excluded.last_attempt_ts
                        ELSE gateway_heartbeat.last_good_ts
                    END,
                    last_quality=excluded.last_quality,
                    last_reason=excluded.last_reason,
                    last_latency_ms=excluded.last_latency_ms,
                    last_mid=excluded.last_mid,
                    last_block_id=excluded.last_block_id",
            )?;
            for outcome in latest.values() {
                stmt.execute(params![
                    outcome.gateway_id,
                    now,
                    format!("{:?}", outcome.quality),
                    outcome.quality_reason,
                    outcome.latency_ms,
                    outcome.mid,
                    outcome.block_id,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Upsert de la lectura en vivo de un tracker (seguidores solares).
    pub fn upsert_tracker(
        &self,
        gateway: &str,
        idx: i64,
        setpoint: i64,
        position: i64,
        manual_sp: i64,
        mode: i64,
        alarm: i64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT INTO tracker_readings (gateway, tracker_idx, setpoint, position, manual_sp, mode, alarm_raw, ts)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(gateway, tracker_idx) DO UPDATE SET
                setpoint=excluded.setpoint, position=excluded.position, manual_sp=excluded.manual_sp,
                mode=excluded.mode, alarm_raw=excluded.alarm_raw, ts=excluded.ts",
            params![
                gateway,
                idx,
                setpoint,
                position,
                manual_sp,
                mode,
                alarm,
                chrono::Utc::now().to_rfc3339()
            ],
        )?;
        Ok(())
    }

    pub fn insert_batch(&mut self, outcomes: &[(Outcome, serde_json::Value)]) -> Result<()> {
        let tx = self.conn.transaction()?;

        {
            let mut stmt_raw = tx.prepare(
                "INSERT INTO raw_blocks (gateway_id, mid, block_id, ts_sample, data_blob)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;

            let mut stmt_read = tx.prepare(
                "INSERT INTO scb_readings (gateway_id, mid, block_id, ts_sample, latency_ms, quality, reason, value_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)"
            )?;

            for (outcome, parsed_val) in outcomes {
                let quality_str = format!("{:?}", outcome.quality);
                let val_str = parsed_val.to_string();

                // Insert Raw
                if let Some(data) = &outcome.raw_data {
                    let mut blob = Vec::with_capacity(data.len() * 2);
                    for w in data {
                        blob.extend_from_slice(&w.to_be_bytes());
                    }
                    stmt_raw.execute(params![
                        outcome.gateway_id,
                        outcome.mid,
                        outcome.block_id,
                        outcome.ts_sample,
                        blob
                    ])?;
                }

                // Insert Reading
                stmt_read.execute(params![
                    outcome.gateway_id,
                    outcome.mid,
                    outcome.block_id,
                    outcome.ts_sample,
                    outcome.latency_ms,
                    quality_str,
                    outcome.quality_reason,
                    val_str
                ])?;

                // Legacy View Update (Best Effort)
                if let Err(_e) = crate::core::legacy::update_live_view(&tx, outcome, parsed_val) {
                    // Log but don't fail the whole batch? Or fail?
                    // Let's log error for now
                    // println!("Legacy Update Failed: {}", e);
                    // Use tracing if available or just ignore for speed?
                    // Better to log
                }
            }
        }

        tx.commit()?;
        Ok(())
    }
}
