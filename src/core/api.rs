use crate::core::state::{SharedCache, SharedContext};
use crate::core::worker::WorkerCommand;
use axum::{
    extract::{Path, Query, State},
    response::sse::{Event, Sse},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::{Stream, StreamExt as _};

// Registro de canales de comando por gateway (para enrutar escrituras Modbus al worker dueño).
pub type WorkerRegistry = Arc<RwLock<HashMap<String, mpsc::Sender<WorkerCommand>>>>;

#[derive(Clone)]
pub struct AppState {
    pub cache: SharedCache,
    pub ctx: SharedContext,
    pub tx: broadcast::Sender<String>, // Broadcasts JSON strings
    pub workers: WorkerRegistry,
    pub historical_db_path: String,
}

#[derive(Deserialize)]
pub struct HistoryQuery {
    gateway: Option<String>,
    mid: Option<u8>,
    hours: Option<u32>,
    units: Option<String>,
}

pub async fn start_api(cache: SharedCache, ctx: SharedContext, tx: broadcast::Sender<String>, workers: WorkerRegistry, historical_db_path: String, port: u16) {
    let state = AppState { cache, ctx, tx, workers, historical_db_path };

    let app = Router::new()
        .route("/", get(list_endpoints))
        .route("/health", get(health_check))
        .route("/snapshot", get(get_snapshot))
        .route("/live", get(sse_handler)) // SSE endpoint
        .route("/gateways", get(get_gateways_list))
        .route("/gateways/:id", get(get_gateway_state))
        .route("/metrics", get(get_metrics))
        .route("/history", get(get_history)) // Historical Data endpoint
        .route("/curtailment", post(set_curtailment_limit)) // Manual MW Curtailment endpoint
        .route("/tracker/setpoint", post(set_tracker_setpoint)) // Control manual de trackers (FC06)
        .fallback(fallback_404)
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    println!("API listening on {}", addr);
    println!("Monitor at: http://localhost:{}/metrics", port);
    println!("Live Stream at: http://localhost:{}/live", port);

    axum::Server::bind(&addr)
        .serve(app.into_make_service())
        .await
        .unwrap();
}

#[derive(Deserialize)]
pub struct CurtailmentPayload {
    pub limit_mw: Option<f64>,
}

async fn set_curtailment_limit(
    State(state): State<AppState>,
    Json(payload): Json<CurtailmentPayload>,
) -> Json<serde_json::Value> {
    if let Ok(mut ctx) = state.ctx.write() {
        ctx.curtailment_limit_mw = payload.limit_mw;
        return Json(serde_json::json!({
            "status": "success",
            "curtailment_limit_mw": payload.limit_mw
        }));
    }
    Json(serde_json::json!({
        "status": "error",
        "message": "Failed to lock context"
    }))
}

#[derive(Deserialize)]
pub struct TrackerSetpointPayload {
    pub gateway: String,             // ej "TRK_PS4B"
    pub tracker_idx: u8,             // 1..6 (índice local dentro del PLC)
    pub mode: Option<u8>,            // 0=Auto, 1=Manual
    pub manual_setpoint: Option<i32>, // grados, se clampa a -52..52
}

// Envía una escritura FC06 al worker dueño del gateway y espera confirmación.
async fn write_register_via_worker(
    cmd_tx: &mpsc::Sender<WorkerCommand>,
    addr: u16,
    value: u16,
) -> Result<(), String> {
    let (resp_tx, resp_rx) = oneshot::channel();
    cmd_tx
        .send(WorkerCommand::WriteRegister { slave: 1, addr, value, resp: resp_tx })
        .await
        .map_err(|_| "worker no disponible".to_string())?;
    match resp_rx.await {
        Ok(r) => r,
        Err(_) => Err("sin respuesta del worker".to_string()),
    }
}

async fn set_tracker_setpoint(
    State(state): State<AppState>,
    Json(p): Json<TrackerSetpointPayload>,
) -> Json<serde_json::Value> {
    if p.tracker_idx < 1 || p.tracker_idx > 6 {
        return Json(serde_json::json!({"status":"error","message":"tracker_idx fuera de rango (1..6)"}));
    }
    let base: u16 = 36 + ((p.tracker_idx as u16 - 1) * 22);

    let cmd_tx = {
        let reg = match state.workers.read() {
            Ok(r) => r,
            Err(_) => return Json(serde_json::json!({"status":"error","message":"registro de workers no disponible"})),
        };
        reg.get(&p.gateway).cloned()
    };
    let cmd_tx = match cmd_tx {
        Some(t) => t,
        None => return Json(serde_json::json!({"status":"error","message":"gateway no encontrado o sin worker activo"})),
    };

    // 1) Modo Auto/Manual (base+11)
    if let Some(mode) = p.mode {
        if let Err(e) = write_register_via_worker(&cmd_tx, base + 11, mode as u16).await {
            return Json(serde_json::json!({"status":"error","message":format!("modo: {}", e)}));
        }
    }
    // 2) Setpoint manual. La UI envía GRADOS; el PLC usa centésimas de grado (×100).
    //    IMPORTANTE: el setpoint manual es un DINT de 32 bits con signo repartido en DOS registros:
    //      base+7 = palabra ALTA, base+8 = palabra BAJA (verificado con raw_blocks: la palabra alta
    //      es siempre la extensión de signo de la baja, 120/120 trackers, 0 excepciones).
    //    Si se escribe SOLO la palabra baja, un valor positivo/cero queda combinado con la palabra
    //    alta vieja (0xFFFF de un negativo previo) => número negativo enorme => el PLC recorta a -52°.
    //    Por eso hay que escribir AMBAS palabras (alta primero, luego baja).
    if let Some(sp) = p.manual_setpoint {
        let centi = (sp * 100).clamp(-5200, 5200); // i32 en rango ±5200 centésimas
        let hi = ((centi >> 16) & 0xFFFF) as u16;  // 0x0000 si positivo/cero, 0xFFFF si negativo
        let lo = (centi & 0xFFFF) as u16;
        if let Err(e) = write_register_via_worker(&cmd_tx, base + 7, hi).await {
            return Json(serde_json::json!({"status":"error","message":format!("setpoint(hi): {}", e)}));
        }
        if let Err(e) = write_register_via_worker(&cmd_tx, base + 8, lo).await {
            return Json(serde_json::json!({"status":"error","message":format!("setpoint(lo): {}", e)}));
        }
    }
    Json(serde_json::json!({"status":"success"}))
}

async fn sse_handler(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    // Subscribe to the broadcast channel
    let rx = state.tx.subscribe();

    // Wrap the receiver in a broadcast stream
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(json_str) => Some(Ok(Event::default().data(json_str))),
        Err(_) => None, // Ignore lag errors
    });

    Sse::new(stream).keep_alive(
        axum::response::sse::KeepAlive::new()
            .interval(std::time::Duration::from_secs(1))
            .text("keep-alive-text"),
    )
}

async fn health_check() -> &'static str {
    "Driver Pro SCADA OK"
}

async fn get_snapshot(State(state): State<AppState>) -> Json<serde_json::Value> {
    let cache = state.cache.read().unwrap();
    Json(serde_json::to_value(&cache.devices).unwrap())
}

async fn get_gateways_list(State(state): State<AppState>) -> Json<Vec<String>> {
    let cache = state.cache.read().unwrap();
    let gateways: Vec<String> = cache.devices.keys().cloned().collect();
    Json(gateways)
}

async fn get_gateway_state(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Json<serde_json::Value> {
    let cache = state.cache.read().unwrap();
    let devices = cache.devices.get(&id);
    Json(serde_json::to_value(devices).unwrap())
}

async fn get_metrics(State(state): State<AppState>) -> Json<serde_json::Value> {
    let cache = state.cache.read().unwrap();

    let mut total_devices = 0;
    let mut good_devices = 0;
    let mut bad_devices = 0;
    let mut stale_devices = 0;
    let mut uncertain_devices = 0;
    let mut offline_devices = 0;
    let mut timeout_devices = 0; // New Counter

    for gw_map in cache.devices.values() {
        total_devices += gw_map.len();
        for dev in gw_map.values() {
            match dev.last_quality {
                crate::core::types::Quality::Good => good_devices += 1,
                crate::core::types::Quality::Bad => {
                    bad_devices += 1;
                    // Check if reason is timeout
                    if let Some(reason) = &dev.last_error {
                        if reason.to_lowercase().contains("timeout") {
                            timeout_devices += 1;
                        }
                    }
                }
                crate::core::types::Quality::Stale => stale_devices += 1,
                crate::core::types::Quality::Uncertain => uncertain_devices += 1,
                crate::core::types::Quality::Offline => {
                    offline_devices += 1;
                    // Offline is usually consecutive timeouts
                    if let Some(reason) = &dev.last_error {
                        if reason.to_lowercase().contains("timeout") {
                            timeout_devices += 1;
                        }
                    }
                }
            }
        }
    }

    let metrics = serde_json::json!({
        "total_devices": total_devices,
        "quality_counts": {
            "good": good_devices,
            "bad": bad_devices,
            "stale": stale_devices,
            "uncertain": uncertain_devices,
            "offline": offline_devices,
            "timeouts": timeout_devices // Added
        }
    });

    Json(metrics)
}

async fn list_endpoints() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "online",
        "endpoints": [
            "/health - Health check",
            "/metrics - Quality metrics",
            "/gateways - List all gateways",
            "/gateways/:id - Gateway details",
            "/snapshot - Full system state"
        ]
    }))
}

async fn fallback_404() -> (axum::http::StatusCode, Json<serde_json::Value>) {
    (
        axum::http::StatusCode::NOT_FOUND,
        Json(serde_json::json!({
            "error": "Not Found",
            "message": "Use / to see available endpoints"
        })),
    )
}

async fn get_history(State(state): State<AppState>, Query(params): Query<HistoryQuery>) -> Json<serde_json::Value> {
    let hours = params.hours.unwrap_or(24);

    let conn = match rusqlite::Connection::open(&state.historical_db_path) {
        Ok(c) => c,
        Err(e) => {
            return Json(serde_json::json!({"error": format!("Cannot open historian DB: {}", e)}))
        }
    };

    // El histórico V2 se expone solo bajo solicitud explícita para validación en sombra.
    // El endpoint existente continúa leyendo la tabla legado y no cambia su contrato.
    let use_v2 = params.units.as_deref() == Some("v2");
    let history_table = if use_v2 { "historico_5m_v2" } else { "historico_5m" };
    if use_v2 {
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='historico_5m_v2')",
                [],
                |row| row.get(0),
            )
            .unwrap_or(false);
        if !exists {
            return Json(serde_json::json!({
                "error": "Historical V2 is not initialized yet",
                "unit_version": 2
            }));
        }
    }

    // Cruzamos con la meteo de cada planta: PS{n} -> METEO_{n} (substr quita el prefijo "PS").
    // LEFT JOIN para que las filas históricas previas (sin meteo) sigan apareciendo con irradiancia nula.
    let mut sql = format!("SELECT h.ts, h.gateway, h.mid, h.v_avg, h.i_total_avg, h.power_kw_avg, h.temp_avg,
                   h.s01, h.s02, h.s03, h.s04, h.s05, h.s06, h.s07, h.s08, h.s09, h.s10, h.s11, h.s12, h.s13, h.s14, h.s15, h.s16, h.s17, h.s18,
                   m.irradiance_avg
                   FROM {} h
                   LEFT JOIN meteo_historico_5m m
                     ON m.ts = h.ts AND m.gateway = ('METEO_' || substr(h.gateway, 3))
                   WHERE h.ts >= ? ", history_table);
    // Umbral como string RFC3339 en UTC, MISMO formato que escribe el historiador
    // (chrono::Utc::now().to_rfc3339()). Comparar strings (y no datetime(h.ts)) es:
    //  1) robusto: no depende de que la versión de SQLite del driver sepa parsear los nanosegundos
    //     + offset del ts. Si datetime(h.ts) devolvía NULL, la consulta no traía NADA ("no hay datos").
    //  2) rápido: usa el índice idx_historico_ts (datetime(h.ts) sobre la columna lo desactivaba => full scan).
    let threshold = (chrono::Utc::now() - chrono::Duration::hours(hours as i64)).to_rfc3339();
    let mut sql_params: Vec<Box<dyn rusqlite::ToSql>> = vec![Box::new(threshold)];

    if let Some(ref gw) = params.gateway {
        sql.push_str(" AND h.gateway = ?");
        sql_params.push(Box::new(gw.clone()));
    }
    if let Some(mid) = params.mid {
        sql.push_str(" AND h.mid = ?");
        sql_params.push(Box::new(mid));
    }

    sql.push_str(" ORDER BY h.ts ASC");

    let mut stmt = match conn.prepare(&sql) {
        Ok(s) => s,
        Err(e) => return Json(serde_json::json!({"error": format!("SQL Prepare Error: {}", e)})),
    };

    let rows = stmt.query_map(rusqlite::params_from_iter(sql_params), |row| {
        let mut string_currents = Vec::new();
        // Read columns 7 through 24 for s01..s18
        for i in 7..=24 {
            let val: Option<f64> = row.get(i)?;
            if let Some(v) = val {
                string_currents.push(v);
            } else {
                string_currents.push(0.0);
            }
        }

        let gateway = row.get::<_, String>(1)?;
        let mid = row.get::<_, u8>(2)?;
        let (inv, scb) = crate::core::types::get_logical_mapping(&gateway, mid);

        // irradiance_avg puede ser NULL (filas previas a la historización de meteo o sin meteo en ese ts)
        let irradiance: Option<f64> = row.get(25)?;

        Ok(serde_json::json!({
            "ts": row.get::<_, String>(0)?,
            "gateway": gateway,
            "mid": mid,
            "inversor": inv,
            "scb": scb,
            "v_avg": row.get::<_, f64>(3)?,
            "i_total_avg": row.get::<_, f64>(4)?,
            "power_kw_avg": row.get::<_, f64>(5)?,
            "temp_avg": row.get::<_, f64>(6)?,
            "irradiance_avg": irradiance,
            "currents": string_currents,
            "unit_version": if use_v2 { 2 } else { 1 },
        }))
    });

    match rows {
        Ok(mapped_rows) => {
            let mut results = Vec::new();
            for r in mapped_rows {
                if let Ok(val) = r {
                    results.push(val);
                }
            }
            Json(serde_json::json!({
                "data": results,
                "unit_version": if use_v2 { 2 } else { 1 },
                "units": if use_v2 {
                    serde_json::json!({"current":"A", "power":"kW", "voltage":"V", "temperature":"C"})
                } else {
                    serde_json::json!({"current":"centiamp", "power":"legacy_x100_kW", "voltage":"V", "temperature":"C"})
                }
            }))
        }
        Err(e) => Json(serde_json::json!({"error": format!("Query Execution Error: {}", e)})),
    }
}
