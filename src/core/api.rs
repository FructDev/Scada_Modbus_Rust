use crate::core::state::{SharedCache, SharedContext};
use axum::{
    extract::{Path, Query, State},
    response::sse::{Event, Sse},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use std::convert::Infallible;
use std::net::SocketAddr;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::{Stream, StreamExt as _};

#[derive(Clone)]
pub struct AppState {
    pub cache: SharedCache,
    pub ctx: SharedContext,
    pub tx: broadcast::Sender<String>, // Broadcasts JSON strings
}

#[derive(Deserialize)]
pub struct HistoryQuery {
    gateway: Option<String>,
    mid: Option<u8>,
    hours: Option<u32>,
}

pub async fn start_api(cache: SharedCache, ctx: SharedContext, tx: broadcast::Sender<String>, port: u16) {
    let state = AppState { cache, ctx, tx };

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

async fn get_history(Query(params): Query<HistoryQuery>) -> Json<serde_json::Value> {
    let hours = params.hours.unwrap_or(24);
    let hist_path =
        r"C:\Users\lfcmn\OneDrive\Desktop\Proyects\girasol-dashboard\data\pv_historical.db";

    let conn = match rusqlite::Connection::open(hist_path) {
        Ok(c) => c,
        Err(e) => {
            return Json(serde_json::json!({"error": format!("Cannot open historian DB: {}", e)}))
        }
    };

    let mut sql = "SELECT ts, gateway, mid, v_avg, i_total_avg, power_kw_avg, temp_avg, 
                   s01, s02, s03, s04, s05, s06, s07, s08, s09, s10, s11, s12, s13, s14, s15, s16, s17, s18 
                   FROM historico_5m WHERE ts >= datetime('now', ?) ".to_string();
    let time_modifier = format!("-{} hours", hours);
    let mut sql_params: Vec<Box<dyn rusqlite::ToSql>> = vec![Box::new(time_modifier)];

    if let Some(ref gw) = params.gateway {
        sql.push_str(" AND gateway = ?");
        sql_params.push(Box::new(gw.clone()));
    }
    if let Some(mid) = params.mid {
        sql.push_str(" AND mid = ?");
        sql_params.push(Box::new(mid));
    }

    sql.push_str(" ORDER BY ts ASC");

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
            "currents": string_currents,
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
            Json(serde_json::json!({"data": results}))
        }
        Err(e) => Json(serde_json::json!({"error": format!("Query Execution Error: {}", e)})),
    }
}
