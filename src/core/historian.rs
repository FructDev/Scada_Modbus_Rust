use crate::core::types::Outcome;
use rusqlite::Connection;
use serde_json::Value;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tokio::time::Duration;

const CENTIAMPS_PER_AMP: f64 = 100.0;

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
        // Voltaje de ESTA muestra (no la suma acumulada).
        let v = data
            .get("voltage_raw")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        self.v_total_sum += v;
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
        // P = V * I de la muestra actual. (Antes usaba self.v_total_sum, la suma
        // acumulada de voltajes, lo que inflaba la potencia en cada muestra.)
        self.power_kw_sum += (v * i_total) / 1000.0;
    }

    fn legacy_averages(&self) -> Option<(f64, f64, f64, f64, [f64; 18])> {
        if self.count == 0 {
            return None;
        }
        let count = self.count as f64;
        Some((
            self.v_total_sum / count,
            self.i_total_sum / count,
            self.power_kw_sum / count,
            self.temp_sum / count,
            self.currents_sum.map(|sum| sum / count),
        ))
    }

    fn v2_averages(&self) -> Option<(f64, f64, f64, f64, [f64; 18])> {
        let (v, i_legacy, p_legacy, temp, currents_legacy) = self.legacy_averages()?;
        Some((
            v,
            i_legacy / CENTIAMPS_PER_AMP,
            p_legacy / CENTIAMPS_PER_AMP,
            temp,
            currents_legacy.map(|current| current / CENTIAMPS_PER_AMP),
        ))
    }
}

// Acumulador para datos meteorológicos durante la ventana de 5 min.
// Guardamos irradiancia (plano de módulo) y temperatura de panel para el Gemelo Digital.
#[derive(Debug)]
struct MeteoAccumulator {
    irradiance_sum: f64,
    panel_temp_sum: f64,
    count: usize,
}

impl MeteoAccumulator {
    fn new() -> Self {
        Self {
            irradiance_sum: 0.0,
            panel_temp_sum: 0.0,
            count: 0,
        }
    }

    fn add(&mut self, data: &Value) {
        // Priorizamos PYR002 (irradiancia inclinada / plano de módulo); fallback a PYR001.
        let irr = data
            .get("PYR002")
            .and_then(|v| v.as_f64())
            .or_else(|| data.get("PYR001").and_then(|v| v.as_f64()))
            .unwrap_or(0.0);
        // Temperatura de panel: primer Pt100 disponible.
        let temp = data.get("Pt100_1").and_then(|v| v.as_f64()).unwrap_or(0.0);

        self.irradiance_sum += irr;
        self.panel_temp_sum += temp;
        self.count += 1;
    }
}

pub struct HistorianActor {
    rx: mpsc::Receiver<(Outcome, Value)>,
    db_path: String,
    // Key: (GatewayID, MID)
    buffer: HashMap<(String, u8), MemoryAccumulator>,
    // Key: GatewayID meteo (ej "METEO_1")
    meteo_buffer: HashMap<String, MeteoAccumulator>,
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
            meteo_buffer: HashMap::new(),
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
                            if outcome.quality == crate::core::types::Quality::Good && !parsed_val.is_null() {
                                if outcome.block_id == "SCB_MAIN" {
                                    let key = (outcome.gateway_id.clone(), outcome.mid);
                                    let entry = self.buffer.entry(key).or_insert_with(MemoryAccumulator::new);
                                    entry.add(&parsed_val);
                                } else if outcome.block_id == "METEO_MAIN" {
                                    let entry = self.meteo_buffer
                                        .entry(outcome.gateway_id.clone())
                                        .or_insert_with(MeteoAccumulator::new);
                                    entry.add(&parsed_val);
                                }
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

            -- V2 en paralelo: misma señal, pero corrientes en A y potencia en kW reales.
            -- La tabla legado permanece intacta hasta completar la validación en campo.
            CREATE TABLE IF NOT EXISTS historico_5m_v2 (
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
                unit_version INTEGER NOT NULL DEFAULT 2,
                PRIMARY KEY (ts, gateway, mid)
            );
            CREATE INDEX IF NOT EXISTS idx_historico_v2_ts ON historico_5m_v2(ts);
            CREATE INDEX IF NOT EXISTS idx_historico_v2_gw_mid ON historico_5m_v2(gateway, mid);

            CREATE TABLE IF NOT EXISTS meteo_historico_5m (
                ts DATETIME NOT NULL,
                gateway TEXT NOT NULL,
                irradiance_avg REAL,
                panel_temp_avg REAL,
                samples_count INTEGER,
                PRIMARY KEY (ts, gateway)
            );
            CREATE INDEX IF NOT EXISTS idx_meteo_historico_ts ON meteo_historico_5m(ts);
            CREATE INDEX IF NOT EXISTS idx_meteo_historico_gw ON meteo_historico_5m(gateway);
        ";

        if let Err(e) = conn.execute_batch(sql) {
            tracing::error!("Historian: Failed to init table: {}", e);
        }
    }

    fn flush_buffer_to_db(&mut self) {
        if self.buffer.is_empty() && self.meteo_buffer.is_empty() {
            return;
        }

        tracing::info!(
            "Historian: Flushing {} SCB + {} meteo aggregated points to DB...",
            self.buffer.len(),
            self.meteo_buffer.len()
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

        let sql_v2 = "
            INSERT INTO historico_5m_v2
            (ts, gateway, mid, v_avg, i_total_avg, power_kw_avg, temp_avg,
             s01, s02, s03, s04, s05, s06, s07, s08, s09, s10, s11, s12,
             s13, s14, s15, s16, s17, s18, samples_count, unit_version)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7,
                    ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19,
                    ?20, ?21, ?22, ?23, ?24, ?25, ?26, 2)
        ";

        for ((gw, mid), acc) in self.buffer.drain() {
            let Some((v_avg, i_avg, p_avg, t_avg, currents_legacy)) = acc.legacy_averages() else {
                continue;
            };
            let (_, i_avg_v2, p_avg_v2, _, currents_v2) = acc
                .v2_averages()
                .expect("legacy_averages already confirmed a non-empty accumulator");

            let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = vec![
                Box::new(ts_str.clone()),
                Box::new(gw.clone()),
                Box::new(mid),
                Box::new(v_avg),
                Box::new(i_avg),
                Box::new(p_avg),
                Box::new(t_avg),
            ];

            for current in currents_legacy {
                params_vec.push(Box::new(current));
            }

            params_vec.push(Box::new(acc.count as i32));

            if let Err(e) = tx.execute(sql, rusqlite::params_from_iter(params_vec)) {
                tracing::error!("Historian Flush: Insert error for mid {}: {}", mid, e);
            }

            let mut params_v2: Vec<Box<dyn rusqlite::ToSql>> = vec![
                Box::new(ts_str.clone()),
                Box::new(gw),
                Box::new(mid),
                Box::new(v_avg),
                Box::new(i_avg_v2),
                Box::new(p_avg_v2),
                Box::new(t_avg),
            ];
            for current in currents_v2 {
                params_v2.push(Box::new(current));
            }
            params_v2.push(Box::new(acc.count as i32));

            if let Err(e) = tx.execute(sql_v2, rusqlite::params_from_iter(params_v2)) {
                tracing::error!("Historian V2 shadow insert error for mid {}: {}", mid, e);
            }
        }

        // --- Flush de datos meteorológicos (irradiancia) en la misma transacción y ts ---
        let meteo_sql = "
            INSERT INTO meteo_historico_5m (ts, gateway, irradiance_avg, panel_temp_avg, samples_count)
            VALUES (?1, ?2, ?3, ?4, ?5)
        ";

        for (gw, acc) in self.meteo_buffer.drain() {
            if acc.count == 0 {
                continue;
            }
            let count = acc.count as f64;
            let irr_avg = acc.irradiance_sum / count;
            let temp_avg = acc.panel_temp_sum / count;

            if let Err(e) = tx.execute(
                meteo_sql,
                rusqlite::params![ts_str, gw, irr_avg, temp_avg, acc.count as i32],
            ) {
                tracing::error!("Historian Flush: Meteo insert error for {}: {}", gw, e);
            }
        }

        if let Err(e) = tx.commit() {
            tracing::error!("Historian Flush: Transaction commit failed: {}", e);
        } else {
            tracing::info!("Historian: Flush complete.");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::MemoryAccumulator;
    use serde_json::json;

    #[test]
    fn v2_converts_centiamps_to_amps_and_real_kw() {
        let mut acc = MemoryAccumulator::new();
        acc.add(&json!({
            "voltage_raw": 1320,
            "temp_raw": 345,
            "currents": [810, 810, 810, 810]
        }));

        let (voltage, total_amps, power_kw, temp_c, currents) = acc.v2_averages().unwrap();
        assert_eq!(voltage, 1320.0);
        assert!((total_amps - 32.4).abs() < 1e-9);
        assert!((power_kw - 42.768).abs() < 1e-9);
        assert_eq!(temp_c, 34.5);
        assert_eq!(currents[0], 8.1);
    }

    #[test]
    fn legacy_and_v2_keep_exact_hundred_to_one_relationship() {
        let mut acc = MemoryAccumulator::new();
        acc.add(&json!({
            "voltage_raw": 1200,
            "temp_raw": 300,
            "currents": [500, 700]
        }));
        acc.add(&json!({
            "voltage_raw": 1300,
            "temp_raw": 320,
            "currents": [600, 800]
        }));

        let legacy = acc.legacy_averages().unwrap();
        let v2 = acc.v2_averages().unwrap();
        assert_eq!(legacy.0, v2.0);
        assert!((legacy.1 / v2.1 - 100.0).abs() < 1e-9);
        assert!((legacy.2 / v2.2 - 100.0).abs() < 1e-9);
        assert_eq!(legacy.3, v2.3);
        assert!((legacy.4[0] / v2.4[0] - 100.0).abs() < 1e-9);
    }
}
