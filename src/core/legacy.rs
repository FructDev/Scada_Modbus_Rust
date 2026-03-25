use crate::core::types::{Outcome, Quality};
use rusqlite::{params, Transaction};
use serde_json::Value;

pub fn update_live_view(
    tx: &Transaction,
    outcome: &Outcome,
    parsed_val: &Value,
) -> rusqlite::Result<()> {
    // Only process SCB_MAIN for now, as that has the analog values
    if outcome.block_id != "SCB_MAIN" {
        return Ok(());
    }

    // 1. Map Keys
    // GatewayID "PS1" -> PowerStation "PS1"
    let ps = &outcome.gateway_id;
    let (inv, scb) = crate::core::types::get_logical_mapping(ps, outcome.mid);

    // 2. Extract Data
    let temp_c = parsed_val
        .get("temp_raw")
        .and_then(|v| v.as_f64())
        .unwrap_or(0.0)
        / 10.0; // Guessing scale 10
    let vdc = parsed_val
        .get("voltage_raw")
        .and_then(|v| v.as_f64())
        .unwrap_or(0.0);

    // Currents s01..s18
    let mut currents = vec![0.0; 18];
    if let Some(arr) = parsed_val.get("currents").and_then(|v| v.as_array()) {
        for (i, val) in arr.iter().enumerate() {
            if i < 18 {
                currents[i] = val.as_f64().unwrap_or(0.0);
            }
        }
    }

    // Calc totals
    let i_total: f64 = currents.iter().sum();
    let i_avg = if i_total > 0.0 { i_total / 18.0 } else { 0.0 };

    // Status
    let estado = match outcome.quality {
        Quality::Good => "ONLINE",
        Quality::Bad => "FAIL",
        Quality::Offline => "OFFLINE",
        _ => "UNKNOWN",
    };

    let ts_str = chrono::Utc::now().to_rfc3339();

    // 2.5 Handle Transient Errors (Null Parsed Value but Good/Tolerated Quality)
    if parsed_val.is_null() {
        // We don't have new VDC/Current data, but the driver decided to tolerate this failure.
        // Or it's a hard failure and we just want to update the status to FAIL without zeroing data.
        let sql = "UPDATE lecturas_live SET ts = ?1, estado = ?2 WHERE power_station = ?3 AND inversor = ?4 AND scb = ?5";
        tx.execute(sql, params![ts_str, estado.to_string(), ps, inv, scb])?;
        return Ok(());
    }

    // 3. Prepare Query (Dynamic columns s01..s18)
    // We construct the query string dynamically or use a fixed one with 18 params
    let s_placeholders = (0..18).map(|_| "?").collect::<Vec<_>>().join(", ");
    let s_updates = (1..=18)
        .map(|i| format!("s{:02}=excluded.s{:02}", i, i))
        .collect::<Vec<_>>()
        .join(", ");

    let sql = format!(
        "INSERT INTO lecturas_live 
        (power_station, inversor, scb, modbus_id, ts, temp_c, vdc, i_avg, i_total, zeros, estado, fail_count, last_error, 
         s01, s02, s03, s04, s05, s06, s07, s08, s09, s10, s11, s12, s13, s14, s15, s16, s17, s18)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 0, ?10, 0, NULL, {})
        ON CONFLICT(power_station, inversor, scb) DO UPDATE SET
            modbus_id=excluded.modbus_id,
            ts=excluded.ts,
            temp_c=excluded.temp_c,
            vdc=excluded.vdc,
            i_avg=excluded.i_avg,
            i_total=excluded.i_total,
            zeros=excluded.zeros,
            estado=excluded.estado,
            fail_count=0,
            last_error=NULL,
            {}",
        s_placeholders, s_updates
    );

    // 4. Execute
    let mut params_vec: Vec<Box<dyn rusqlite::ToSql>> = vec![
        Box::new(ps.clone()),
        Box::new(inv),
        Box::new(scb),
        Box::new(scb), // modbus_id same as scb for now
        Box::new(ts_str),
        Box::new(temp_c),
        Box::new(vdc),
        Box::new(i_avg),
        Box::new(i_total),
        Box::new(estado.to_string()),
    ];

    for c in currents {
        params_vec.push(Box::new(c));
    }

    // Rusqlite requires refs to the boxes
    // This is getting messy with dynamic params.
    // Let's use standard params! macro with 18 named args? No.
    // We can use `tx.execute(&sql, rusqlite::params_from_iter(params_vec))`

    tx.execute(&sql, rusqlite::params_from_iter(params_vec))?;

    Ok(())
}
