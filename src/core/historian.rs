use crate::core::types::Outcome;
use rusqlite::Connection;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tokio::time::Duration;

// A record we hold in memory during the 5-minute window
#[derive(Debug)]
struct MemoryAccumulator {
    v_total_sum: f64,
    i_total_sum: f64,
    temp_sum: f64,
    power_kw_sum: f64,
    count: usize,
    // Add arrays for individual string currents if needed (s01..s18)
    currents_sum: [f64; 18],
}

impl MemoryAccumulator {
    fn new() -> Self {
        Self {
            v_total_sum: 0.0,
            i_total_sum: 0.0,
            temp_sum: 0.0,
            power_kw_sum: 0.0,
            count: 0,
            currents_sum: [0.0; 18],
        }
    }

    fn add(&mut self, data: &Value) {
        self.count += 1;
        self.v_total_sum += data
            .get("voltage_raw")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        self.temp_sum += data.get("temp_raw").and_then(|v| v.as_f64()).unwrap_or(0.0) / 10.0;

        let mut i_total = 0.0;
        if let Some(arr) = data.get("currents").and_then(|v| v.as_array()) {
            for (i, val) in arr.iter().enumerate().take(18) {
                let current = val.as_f64().unwrap_or(0.0);
                self.currents_sum[i] += current;
                i_total += current;
            }
        }
        self.i_total_sum += i_total;
        self.power_kw_sum += (self.v_total_sum * i_total) / 1000.0; // P = V*I approx
    }
}

pub struct HistorianActor {
    rx: mpsc::Receiver<(Outcome, Value)>,
    db_path: String,
    // Key: (GatewayID, MID)
    buffer: HashMap<(String, u8), MemoryAccumulator>,
    interval_seconds: u64,
}

impl HistorianActor {
    pub fn new(
        rx: mpsc::Receiver<(Outcome, Value)>,
        db_path: String,
        interval_seconds: u64,
    ) -> Self {
        Self {
            rx,
            db_path,
            buffer: HashMap::new(),
            interval_seconds,
        }
    }

    pub async fn run(mut self) {
        tracing::info!(
            "SQLite Historian Actor started. Downsampling every {}s.",
            self.interval_seconds
        );

        // Ensure table exists
        self.init_db();

        let mut next_flush =
            tokio::time::Instant::now() + Duration::from_secs(self.interval_seconds);

        loop {
            tokio::select! {
                res = self.rx.recv() => {
                    match res {
                        Some((outcome, parsed_val)) => {
                            if outcome.quality == crate::core::types::Quality::Good && outcome.block_id == "SCB_MAIN" && !parsed_val.is_null() {
                                let key = (outcome.gateway_id.clone(), outcome.mid);
                                let entry = self.buffer.entry(key).or_insert_with(MemoryAccumulator::new);
                                entry.add(&parsed_val);
                            }
                        }
                        None => {
                            tracing::info!("Historian channel closed. Shutting down.");
                            self.flush_buffer_to_db();
                            break;
                        }
                    }
                }
                _ = tokio::time::sleep_until(next_flush) => {
                    self.flush_buffer_to_db();
                    next_flush = tokio::time::Instant::now() + Duration::from_secs(self.interval_seconds);
                }
            }
        }
    }

    fn init_db(&self) {
        let conn = match Connection::open(&self.db_path) {
            Ok(c) => c,
            Err(e) => {
                tracing::error!("Historian: Failed to open {}, error: {}", self.db_path, e);
                return;
            }
        };

        // Create table optimized for Time Series in SQLite
        let sql = "
            CREATE TABLE IF NOT EXISTS historico_5m (
                ts DATETIME NOT NULL,
                gateway TEXT NOT NULL,
                mid INTEGER NOT NULL,
                v_avg REAL,
                i_total_avg REAL,
                power_kw_avg REAL,
                temp_avg REAL,
                s01 REAL, s02 REAL, s03 REAL, s04 REAL, s05 REAL, s06 REAL,
                s07 REAL, s08 REAL, s09 REAL, s10 REAL, s11 REAL, s12 REAL,
                s13 REAL, s14 REAL, s15 REAL, s16 REAL, s17 REAL, s18 REAL,
                samples_count INTEGER,
                PRIMARY KEY (ts, gateway, mid)
            );
            CREATE INDEX IF NOT EXISTS idx_historico_ts ON historico_5m(ts);
            CREATE INDEX IF NOT EXISTS idx_historico_gw_mid ON historico_5m(gateway, mid);
        ";

        if let Err(e) = conn.execute_batch(sql) {
            tracing::error!("Historian: Failed to init table: {}", e);
        }
    }

    fn flush_buffer_to_db(&mut self) {
        if self.buffer.is_empty() {
            return;
        }

        tracing::info!(
            "Historian: Flushing {} aggregated points to DB...",
            self.buffer.len()
        );

        let mut conn = match Connection::open(&self.db_path) {
            Ok(c) => c,
            Err(e) => {
                tracing::error!("Historian Flush: Cannot open SQLite: {}", e);
                return;
            }
        };

        let ts_str = chrono::Utc::now().to_rfc3339();

        // Use a transaction for fast bulk inserts
        let tx = match conn.transaction() {
            Ok(t) => t,
            Err(e) => {
                tracing::error!("Historian Flush: Failed to start transaction: {}", e);
                return;
            }
        };

        let sql = "
            INSERT INTO historico_5m 
            (ts, gateway, mid, v_avg, i_total_avg, power_kw_avg, temp_avg, 
             s01, s02, s03, s04, s05, s06, s07, s08, s09, s10, s11, s12, 
             s13, s14, s15, s16, s17, s18, samples_count)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 
                    ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, 
                    ?20, ?21, ?22, ?23, ?24, ?25, ?26)
        ";

        for ((gw, mid), acc) in self.buffer.drain() {
            let count = acc.count as f64;
            if count == 0.0 {
                continue;
            }

            // Calculate Averages
            let v_avg = acc.v_total_sum / count;
            let i_avg = acc.i_total_sum / count;
            let p_avg = acc.power_kw_sum / count;
            let t_avg = acc.temp_sum / count;

            let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = vec![
                Box::new(ts_str.clone()),
                Box::new(gw),
                Box::new(mid),
                Box::new(v_avg),
                Box::new(i_avg),
                Box::new(p_avg),
                Box::new(t_avg),
            ];

            for s_sum in acc.currents_sum {
                params_vec.push(Box::new(s_sum / count)); // Average string current
            }

            params_vec.push(Box::new(acc.count as i32));

            if let Err(e) = tx.execute(sql, rusqlite::params_from_iter(params_vec)) {
                tracing::error!("Historian Flush: Insert error for mid {}: {}", mid, e);
            }
        }

        if let Err(e) = tx.commit() {
            tracing::error!("Historian Flush: Transaction commit failed: {}", e);
        } else {
            tracing::info!("Historian: Flush complete.");
        }
    }
}
