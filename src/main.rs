mod core;

use core::config::UserConfig;
use core::types::{Outcome, Quality};
use core::worker::GatewayWorker;
use std::sync::Arc;
use std::sync::RwLock;
use tokio::sync::mpsc;

#[tokio::main]
async fn main() {
    // 0. Initialize Logging
    tracing_subscriber::fmt()
        .with_env_filter("info") // Default to info, can be overridden by RUST_LOG
        .init();

    tracing::info!("Starting Modbus Driver Pro (SCADA)...");

    // --- FASE 3: OBSERVABILIDAD PROMETHEUS ---
    // Exponer el endpoint estándar /metrics de Prometheus en el puerto 9000
    // metrics-exporter-prometheus levanta su propio mini-servidor HTTP
    metrics_exporter_prometheus::PrometheusBuilder::new()
        .with_http_listener(([0, 0, 0, 0], 9000))
        .install()
        .expect("Failed to install Prometheus recorder");
    tracing::info!("Prometheus Metrics exported on http://0.0.0.0:9000/metrics");

    // 1. Load Config
    // In a real app we might watch the file for changes.
    let config_content = match std::fs::read_to_string("config.toml") {
        Ok(c) => c,
        Err(_) => {
            eprintln!("config.toml not found!");
            return;
        }
    };

    let user_config: UserConfig = match toml::from_str(&config_content) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Failed to parse config: {}", e);
            return;
        }
    };

    let database_paths = user_config.resolved_database_paths();
    let config = user_config.to_runtime();

    tracing::info!("Live database: {}", database_paths.live);
    tracing::info!("Historical database: {}", database_paths.historical);

    println!(
        "Loaded configuration for {} gateways.",
        config.gateways.len()
    );

    // 2. Build Parser Map
    // We make it thread-safe so it can be updated by the hot-reload task
    let block_parsers = Arc::new(RwLock::new(
        std::collections::HashMap::<String, String>::new(),
    ));
    {
        let mut parsers = block_parsers.write().unwrap();
        for gw in &config.gateways {
            for dev in &gw.devices {
                for block in &dev.blocks {
                    parsers.insert(block.id.clone(), block.parser.clone());
                }
            }
        }
    }

    // "Cinta Transportadora": 5000 slots to absorb DB latency spikes
    let (tx, mut rx) = mpsc::channel::<Outcome>(5000);

    // Track active workers to shut them down later
    type WorkerRegistry = Arc<
        RwLock<std::collections::HashMap<String, mpsc::Sender<crate::core::worker::WorkerCommand>>>,
    >;
    let active_workers: WorkerRegistry = Arc::new(RwLock::new(std::collections::HashMap::new()));

    // Helper closure to spawn a gateway worker
    let spawn_worker = |gw_config: core::config::GatewayConfig,
                        groups: Vec<core::config::GroupConfig>,
                        tx_clone: mpsc::Sender<Outcome>,
                        registry: WorkerRegistry| {
        let (cmd_tx, cmd_rx) = mpsc::channel(10);
        let gw_id = gw_config.id.clone();

        // Register the shutdown channel
        if let Ok(mut reg) = registry.write() {
            reg.insert(gw_id.clone(), cmd_tx);
        }

        tokio::spawn(async move {
            match GatewayWorker::new(gw_config, groups, tx_clone, cmd_rx) {
                Ok(mut worker) => worker.run().await,
                Err(e) => tracing::error!("Failed to create worker for {}: {}", gw_id, e),
            }
        });
    };

    // Initial Spawn
    {
        let groups_ref = config.groups.clone();
        for gw_config in config.gateways {
            let tx_clone = tx.clone();
            spawn_worker(
                gw_config,
                groups_ref.clone(),
                tx_clone,
                active_workers.clone(),
            );
        }
    }

    // --- FASE 4: HOT RELOAD (Zero Downtime Config) ---
    use notify::event::ModifyKind;
    use notify::{EventKind, RecursiveMode, Watcher};

    let active_workers_reload = active_workers.clone();
    let tx_reload = tx.clone();
    let parsers_reload = block_parsers.clone();

    tokio::spawn(async move {
        let (notify_tx, mut notify_rx) = mpsc::channel(1);

        let mut watcher = notify::recommended_watcher(move |res| {
            if let Ok(event) = res {
                let _ = notify_tx.blocking_send(event);
            }
        })
        .expect("Failed to create file watcher");

        watcher
            .watch(
                std::path::Path::new("config.toml"),
                RecursiveMode::NonRecursive,
            )
            .expect("Failed to watch config.toml");

        loop {
            if let Some(event) = notify_rx.recv().await {
                // Only react to file modifications
                if let EventKind::Modify(ModifyKind::Data(_)) = event.kind {
                    tracing::info!("config.toml modified! Hot-Reloading Configuration...");

                    // Simple debounce: wait a bit for file write to complete
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

                    let new_config_content = match std::fs::read_to_string("config.toml") {
                        Ok(c) => c,
                        Err(e) => {
                            tracing::error!("Reload error: {}", e);
                            continue;
                        }
                    };

                    let new_user_config: UserConfig = match toml::from_str(&new_config_content) {
                        Ok(c) => c,
                        Err(e) => {
                            tracing::error!("Config syntax error: {}", e);
                            continue;
                        }
                    };

                    let new_config = new_user_config.to_runtime();

                    // Update Parsers
                    {
                        let mut p = parsers_reload.write().unwrap();
                        p.clear();
                        for gw in &new_config.gateways {
                            for dev in &gw.devices {
                                for block in &dev.blocks {
                                    p.insert(block.id.clone(), block.parser.clone());
                                }
                            }
                        }
                    }

                    // For absolute simplicity in this demo: shut down ALL old workers and spawn ALL new ones.
                    // In a production system, you'd calculate the diff and only restart changed gateways.
                    {
                        let mut reg = active_workers_reload.write().unwrap();
                        for (gw_id, cmd_tx) in reg.drain() {
                            tracing::info!("Shutting down old worker: {}", gw_id);
                            let _ = cmd_tx.try_send(crate::core::worker::WorkerCommand::Shutdown);
                        }
                    }

                    tokio::time::sleep(std::time::Duration::from_millis(1000)).await;

                    // Spawn New Workers
                    let groups_ref = new_config.groups.clone();
                    for gw_config in new_config.gateways {
                        tracing::info!("Starting new worker: {}", gw_config.id);
                        let txc = tx_reload.clone();
                        spawn_worker(
                            gw_config,
                            groups_ref.clone(),
                            txc,
                            active_workers_reload.clone(),
                        );
                    }

                    tracing::info!("Hot-Reload Complete.");
                }
            }
        }
    });

    // 4. Initialize DB and Cache
    // Shared path for Girasol Dashboard
    let mut db = core::db::Database::new(&database_paths.live).expect("Failed to init DB");
    if let Err(e) = db.start_driver_heartbeat() {
        tracing::error!("Failed to initialize driver heartbeat: {}", e);
    }

    let cache = Arc::new(RwLock::new(core::state::DriverCache::default()));
    let cache_for_api = cache.clone();

    // --- FASE 6: CONTEXT ENGINE (CLIMA & CURTAILMENT) ---
    let global_context = crate::core::state::SharedContext::default();
    let ctx_for_api = global_context.clone();

    // Create SSE Broadcast Channel (100 in-flight messages capacity)
    let (sse_tx, _) = tokio::sync::broadcast::channel::<String>(100);
    let sse_tx_clone = sse_tx.clone();

    // Spawn API
    let workers_for_api = active_workers.clone();
    let historical_path_for_api = database_paths.historical.clone();
    tokio::spawn(async move {
        core::api::start_api(
            cache_for_api,
            ctx_for_api,
            sse_tx_clone,
            workers_for_api,
            historical_path_for_api,
            3030,
        ).await;
    });

    // --- FASE 2: STORE & FORWARD (DB Resilience) ---
    // A secondary buffer protected by a Mutex for failed batches
    let write_ahead_cache: Arc<std::sync::Mutex<Vec<(Outcome, serde_json::Value)>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    let cache_for_retry = write_ahead_cache.clone();
    let retry_db_path = database_paths.live.clone();

    // Background Retry Task
    tokio::spawn(async move {
        // Each thread needs its own DB connection in SQLite
        let mut retry_db = match core::db::Database::new(&retry_db_path) {
            Ok(db) => db,
            Err(e) => {
                tracing::error!("Retry Task: Failed to open DB: {}", e);
                return;
            }
        };

        loop {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await; // Retry every 5s

            let mut items_to_retry = Vec::new();
            {
                // Quickly lock, swap contents, and unlock to avoid holding the Mutex during slow DB IO
                let mut guard = match cache_for_retry.lock() {
                    Ok(g) => g,
                    Err(_) => continue, // Poisoned mutex
                };
                if guard.is_empty() {
                    continue;
                }
                std::mem::swap(&mut items_to_retry, &mut *guard);
            }

            tracing::info!(
                "Store & Forward: Attempting to write {} pending records...",
                items_to_retry.len()
            );

            // Try to insert in chunks to avoid massive lockups
            let chunk_size = 50;
            let mut failed_items = Vec::new();

            for chunk in items_to_retry.chunks(chunk_size) {
                if let Err(e) = retry_db.insert_batch(chunk) {
                    tracing::warn!("Retry Batch failed: {}. Re-queueing chunk...", e);
                    failed_items.extend_from_slice(chunk);
                }
            }

            // Put failed items back into the queue
            if !failed_items.is_empty() {
                if let Ok(mut guard) = cache_for_retry.lock() {
                    guard.extend(failed_items);
                    tracing::warn!(
                        "Store & Forward: Re-queued pending records. Total in cache: {}",
                        guard.len()
                    );
                }
            } else {
                tracing::info!("Store & Forward: Successfully flushed all pending records.");
            }
        }
    });

    // --- FASE 5: HISTORIAN (Rollups) ---
    // Create channel for historian
    let (historian_tx, historian_rx) = mpsc::channel::<(Outcome, serde_json::Value)>(5000);
    let hist_path = database_paths.historical.clone();
    tokio::spawn(async move {
        // Run historian writing to a dedicated pv_historical.db, flush every 5 minutes (300 seconds)
        let actor = core::historian::HistorianActor::new(historian_rx, hist_path, 300);
        actor.run().await;
    });

    // 4. Result Collector Loop
    println!("Driver running. Listening for results...");

    // Track last quality to suppress repetitive logs
    // Key: (GatewayID, MID, BlockID) -> Quality
    let mut last_states: std::collections::HashMap<(String, u8, String), Quality> =
        std::collections::HashMap::new();

    // --- FASE 4: DEADBAND (Report by Exception) ---
    // Track the last recorded analog values to avoid writing identical data to SQLite
    // Key: (GatewayID, MID, BlockID) -> serde_json::Value
    let mut deadband_cache: std::collections::HashMap<(String, u8, String), serde_json::Value> =
        std::collections::HashMap::new();

    // Batch Buffer
    let mut batch_buffer: Vec<(Outcome, serde_json::Value)> = Vec::with_capacity(100);
    const BATCH_SIZE: usize = 50;
    const BATCH_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

    // Heartbeat independiente del deadband: se consolida como máximo cada 5 segundos.
    let mut latest_gateway_heartbeats: std::collections::HashMap<String, Outcome> =
        std::collections::HashMap::new();
    let mut last_heartbeat_flush = tokio::time::Instant::now();
    const HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

    // --- FASE 6: CONTEXT ENGINE (CLIMA & CURTAILMENT) ---
    // Moved to early initialization to pass to API

    loop {
        let timeout = tokio::time::sleep(BATCH_TIMEOUT);
        tokio::pin!(timeout);

        tokio::select! {
            res = rx.recv() => {
                match res {
                    Some(outcome) => {
                        // Guardamos la calidad de transporte original antes del debounce de estado.
                        latest_gateway_heartbeats
                            .insert(outcome.gateway_id.clone(), outcome.clone());
                        let key = (outcome.gateway_id.clone(), outcome.mid, outcome.block_id.clone());
                        let prev_qual = last_states.get(&key).cloned();

                        let mut status_changed = false;
                        let should_log = match prev_qual {
                            Some(q) => {
                                if q != outcome.quality { status_changed = true; true } else { false }
                            },
                            None => { status_changed = true; outcome.quality != Quality::Good },
                        };

                        if should_log {
                            tracing::info!(
                                gateway=%outcome.gateway_id,
                                mid=%outcome.mid,
                                block=%outcome.block_id,
                                status=?outcome.quality,
                                latency=%outcome.latency_ms,
                                reason=%outcome.quality_reason,
                                "Status Changed"
                            );
                            last_states.insert(key.clone(), outcome.quality);
                        } else if outcome.quality != Quality::Good {
                             tracing::debug!(gateway=%outcome.gateway_id, "Repetitive Error: {:?}", outcome.quality);
                        }

                        // Read from thread-safe parser map
                        let parser_type = {
                            let p = block_parsers.read().unwrap();
                            p.get(&outcome.block_id).cloned().unwrap_or_else(|| "raw".to_string())
                        };

                        let parsed_val = if let Some(raw) = &outcome.raw_data {
                            core::parser::parse(&parser_type, raw, &outcome.gateway_id)
                        } else {
                            serde_json::json!(null)
                        };

                        // --- MOTOR DE CONTEXTO (METEO & CURTAILMENT) ---
                        // Update global context states based on incoming Meteo or PPC data
                        if outcome.block_id == "METEO_MAIN" && !parsed_val.is_null() {
                            let mut ctx = global_context.write().unwrap();
                            // Priorizar Irradiancia Inclinada (PYR002) para el Gemelo Digital
                            if let Some(pyr) = parsed_val.get("PYR002").and_then(|v| v.as_f64()).or_else(|| {
                                parsed_val.get("PYR001").and_then(|v| v.as_f64())
                            }) {
                                ctx.irradiance_wm2 = pyr;
                            }
                            if let Some(temp) = parsed_val.get("Pt100_1").and_then(|v| v.as_f64()) {
                                ctx.panel_temp_c = temp;
                            }
                        } else if outcome.block_id == "PPC_MAIN" && !parsed_val.is_null() {
                            // Curtailement is now driven manually by the Frontend via the /curtailment POST API
                            // rather than by parsing a Modbus flag here.
                        }

                        let mut outcome = outcome; // Make outcome mutable to overwrite quality

                        if outcome.block_id == "SCB_MAIN" {
                            if let Ok(mut c) = cache.write() {
                                outcome.quality = c.update(&outcome);
                                // Broadcast the newly updated state
                                if let Some(gw_map) = c.devices.get(&outcome.gateway_id) {
                                    if let Some(dev_state) = gw_map.get(&outcome.mid) {
                                         let (inv, scb) = core::types::get_logical_mapping(&outcome.gateway_id, outcome.mid);
                                         
                                         // Evaluate Context for Alarm Silence and Digital Twin
                                         let mut alarm_silenced = false;
                                         let mut expected_current = 0.0;
                                         let mut health_score_pct = 100.0;

                                         {
                                             let ctx = global_context.read().unwrap();
                                             // 1. Condición Lógica de Alarmas
                                             // Si el Setpoint manual desde el front es menor a 119 MW, hay curtailment
                                             let is_curtailed = ctx.curtailment_limit_mw.unwrap_or(120.0) < 119.0;

                                             if ctx.irradiance_wm2 < 200.0 || is_curtailed {
                                                 alarm_silenced = true;
                                             }

                                             // 2. Cálculo Teórico (Fórmula Genérica de Panel)
                                             // STC (Condiciones Estándar): 1000 W/m2, 25°C.
                                             // Isc_ref = Corriente de cortocircuito del string asumiendo paneles de ~9A o 10A por string. Configurar luego a la realidad.
                                             let isc_ref = 9.5; // Placeholder Corriente Maxima Estandar de String
                                             let temp_coef_isc = 0.0005; // ~0.05% por °C suele subir la corriente (cae el voltaje, sube Isc minimamente) 
                                             
                                             // Si la irradiancia es 0, no esperamos nada
                                             if ctx.irradiance_wm2 > 10.0 {
                                                 // Corrección por temperatura: I_esperada = I_ref * (Irradiancia/1000) * [1 + alfa*(T_panel - 25)]
                                                 expected_current = isc_ref 
                                                                    * (ctx.irradiance_wm2 / 1000.0) 
                                                                    * (1.0 + temp_coef_isc * (ctx.panel_temp_c - 25.0));
                                             }
                                         }

                                         // Calcular Health Score (Rendimiento del String vs Teórico)
                                         // Buscamos sacar un promedio rápido de los primeros 18 strings de la caja
                                         if let Some(currents) = parsed_val.get("currents").and_then(|v| v.as_array()) {
                                              let mut sum = 0.0;
                                              let mut count = 0;
                                              for val in currents.iter().take(18) {
                                                  if let Some(c) = val.as_f64() {
                                                      sum += c;
                                                      count += 1;
                                                  }
                                              }
                                              if count > 0 && expected_current > 1.0 {
                                                  let avg_current = sum / (count as f64);
                                                  health_score_pct = (avg_current / expected_current) * 100.0;
                                                  
                                                  // Limitar score razonablemente
                                                  if health_score_pct > 110.0 { health_score_pct = 110.0; } // Pequeño over-perf o reflejos 
                                              }
                                         }

                                         let mut enriched_data = parsed_val.clone();
                                         if let Some(obj) = enriched_data.as_object_mut() {
                                             obj.insert("expected_current".to_string(), serde_json::json!(expected_current));
                                             obj.insert("health_score_pct".to_string(), serde_json::json!(health_score_pct));
                                         }

                                         let msg = serde_json::json!({
                                             "gateway_id": outcome.gateway_id,
                                             "mid": outcome.mid,
                                             "inversor": inv,
                                             "scb": scb,
                                             "state": dev_state,
                                             "alarm_silenced": alarm_silenced,
                                             "data": enriched_data
                                         });
                                         let _ = sse_tx.send(msg.to_string());
                                     } // Close if let Some(dev_state)
                                 } // Close if let Some(gw_map)

                                 // Check if Debounced Status changed (for deadband bypass)
                                 if Some(outcome.quality) != prev_qual { status_changed = true; }
                            } // Close c.update
                        } else if outcome.block_id == "METEO_MAIN" && outcome.quality == Quality::Good {
                            // Emitir METEO por SSE
                            let msg = serde_json::json!({
                                "gateway_id": outcome.gateway_id,
                                "mid": outcome.mid,
                                "alarm_silenced": false,
                                "state": {"last_quality": "Good"},
                                "data": parsed_val
                            });
                            let _ = sse_tx.send(msg.to_string());
                        } else if outcome.block_id == "TRACKER_MAIN" && outcome.quality == Quality::Good {
                            // Seguidores solares: persistir cada tracker (tabla aislada) y emitir por SSE
                            if let Some(arr) = parsed_val.get("trackers").and_then(|v| v.as_array()) {
                                for t in arr {
                                    let idx = t.get("idx").and_then(|v| v.as_i64()).unwrap_or(0);
                                    let sp = t.get("setpoint").and_then(|v| v.as_i64()).unwrap_or(0);
                                    let pos = t.get("position").and_then(|v| v.as_i64()).unwrap_or(0);
                                    let msp = t.get("manual_sp").and_then(|v| v.as_i64()).unwrap_or(0);
                                    let mode = t.get("mode").and_then(|v| v.as_i64()).unwrap_or(0);
                                    let alarm = t.get("raw_alarm").and_then(|v| v.as_i64()).unwrap_or(0);
                                    let _ = db.upsert_tracker(&outcome.gateway_id, idx, sp, pos, msp, mode, alarm);
                                }
                            }
                            let msg = serde_json::json!({
                                "type": "tracker",
                                "gateway_id": outcome.gateway_id,
                                "data": parsed_val
                            });
                            let _ = sse_tx.send(msg.to_string());
                        }

                        if !parsed_val.is_null() && outcome.quality == Quality::Good {
                            tracing::debug!(gateway=%outcome.gateway_id, "Data Recv: {}", parsed_val);

                            // DISPATCH TO HISTORIAN
                            let _ = historian_tx.try_send((outcome.clone(), parsed_val.clone()));
                        }

                        // --- DEADBAND EVALUATION ---
                        let mut should_write_to_db = false;

                        if status_changed || outcome.quality != Quality::Good {
                            // Always write if status changed, or if it's struggling (to update timestamps/errors)
                            should_write_to_db = true;
                        } else {
                            // Status is Good and unchanged. Evaluate analog changes.
                            if let Some(last_val) = deadband_cache.get(&key) {
                                // Simplified Deadband: Direct JSON comparison.
                                // In a strictly Pro scenario, we would parse VDC and calculate absolute differences: `(vdc - last_vdc).abs() > 0.5`.
                                // For now, if the JSON string representation changed at all, we record it.
                                if parsed_val != *last_val {
                                    should_write_to_db = true;
                                }
                            } else {
                                // First time seeing this data
                                should_write_to_db = true;
                            }
                        }

                        if should_write_to_db {
                            if outcome.quality == Quality::Good {
                                deadband_cache.insert(key.clone(), parsed_val.clone());
                            }
                            batch_buffer.push((outcome, parsed_val));
                        }

                        if batch_buffer.len() >= BATCH_SIZE {
                            if let Err(e) = db.insert_batch(&batch_buffer) {
                                tracing::error!("DB Batch Error (Locked?): {}. Sending to Store & Forward Buffer.", e);
                                if let Ok(mut guard) = write_ahead_cache.lock() {
                                    guard.append(&mut batch_buffer);
                                }
                            } else {
                                batch_buffer.clear();
                            }
                        }

                        if last_heartbeat_flush.elapsed() >= HEARTBEAT_INTERVAL {
                            match db.flush_heartbeats(&latest_gateway_heartbeats) {
                                Ok(()) => latest_gateway_heartbeats.clear(),
                                Err(e) => tracing::warn!("Heartbeat flush failed: {}", e),
                            }
                            last_heartbeat_flush = tokio::time::Instant::now();
                        }
                    }
                    None => {
                        if !batch_buffer.is_empty() {
                             if let Err(_) = db.insert_batch(&batch_buffer) {
                                 // System shutting down, best effort to queue it
                                 if let Ok(mut guard) = write_ahead_cache.lock() {
                                    guard.append(&mut batch_buffer);
                                 }
                             }
                        }
                        break;
                    }
                }
            }
            _ = &mut timeout => {
                if !batch_buffer.is_empty() {
                    if let Err(e) = db.insert_batch(&batch_buffer) {
                        tracing::error!("DB Batch Timeout Error (Locked?): {}. Sending to Store & Forward Buffer.", e);
                        if let Ok(mut guard) = write_ahead_cache.lock() {
                            guard.append(&mut batch_buffer);
                        }
                    } else {
                        batch_buffer.clear();
                    }
                }
                if last_heartbeat_flush.elapsed() >= HEARTBEAT_INTERVAL {
                    match db.flush_heartbeats(&latest_gateway_heartbeats) {
                        Ok(()) => latest_gateway_heartbeats.clear(),
                        Err(e) => tracing::warn!("Heartbeat flush failed: {}", e),
                    }
                    last_heartbeat_flush = tokio::time::Instant::now();
                }
            }
        }
    }
}
