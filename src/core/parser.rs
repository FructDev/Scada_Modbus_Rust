use serde_json::json;

pub fn parse(parser_type: &str, data: &[u16], gateway_id: &str) -> serde_json::Value {
    match parser_type {
        "scb_standard" | "scb" => parse_scb(data),
        "bits" => parse_bits(data),
        "scb_18_strings" => parse_18_strings(data),
        "meteo_full" => parse_meteo(data, gateway_id),
        "ppc_read" => parse_ppc(data),
        "tracker" => parse_tracker(data),
        _ => json!({"raw": data}),
    }
}

// Decodifica el bloque de un PLC "Controlador 6X" (registros 36..158, leídos en un solo bloque).
// Por tracker N (1..6): base = (N-1)*22 dentro del bloque -> Setpoint, Posición(+5), Manual SP(+8),
// Auto/Manual(+11, 0=Auto 1=Manual), Alarma(+12, bitfield). Los ángulos son i16 con signo (-52..+52).
fn parse_tracker(data: &[u16]) -> serde_json::Value {
    let mut trackers = Vec::new();
    for n in 0..6 {
        let base = n * 22;
        if base + 12 >= data.len() {
            break;
        }
        let setpoint = data[base] as i16;
        let position = data[base + 4] as i16; // reg base+4 = posición real (verificado en campo)
        let manual_sp = data[base + 8] as i16;
        let mode = data[base + 11];
        let alarm = data[base + 12];
        trackers.push(json!({
            "idx": n + 1,
            "setpoint": setpoint,
            "position": position,
            "manual_sp": manual_sp,
            "mode": mode,
            "raw_alarm": alarm,
            "has_alarm": alarm != 0,
            "alarms": {
                "not_at_setpoint": (alarm & 1) != 0,
                "encoder_error": (alarm & 2) != 0,
                "motor_lockout": (alarm & 4) != 0,
                "motor_on_too_long": (alarm & 256) != 0
            }
        }));
    }
    json!({ "trackers": trackers })
}

fn parse_ppc(data: &[u16]) -> serde_json::Value {
    if data.len() < 2 {
        return json!({"error": "insufficient_ppc_data"});
    }

    // Leemos el Setpoint asumiendo un Float32 o Int32. 
    // Por simplicidad para el Curtailment, usaremos el f32_from_regs que creamos.
    let setpoint_mw = f32_from_regs(data[0], data[1]);

    // La lógica de Curtailment: Si el Setpoint Nominal de 120MW baja, estamos limitados.
    // Usamos < 119.0 para evitar falso positivo por fluctuaciones decimales flotantes (ej. 119.99MW)
    let is_curtailed = setpoint_mw < 119.0 && setpoint_mw > 0.0;

    json!({
        "setpoint_mw": setpoint_mw,
        "curtailment_active": is_curtailed
    })
}

// Helper para convertir 2 registros Modbus (32 bits) a Float IEEE 754
// Muchos dataloggers como Campbell o similares envían Little-Endian Word Swap (CDAB)
// O sea, el word[0] es la parte baja y word[1] la parte alta de la mantisa/exponente.
fn f32_from_regs(word1: u16, word2: u16) -> f32 {
    let bits = ((word2 as u32) << 16) | (word1 as u32);
    f32::from_bits(bits)
}

fn parse_meteo(data: &[u16], gateway_id: &str) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    
    // Base common sensors if valid
    if data.len() >= 14 {
        map.insert("AirTC".to_string(), json!(f32_from_regs(data[12], data[13])));
    }
    if data.len() >= 16 {
        map.insert("HumR".to_string(), json!(f32_from_regs(data[14], data[15])));
    }

    match gateway_id {
        // 1. Perfil "Simple Estándar": METEO_2, METEO_3, METEO_13
        "METEO_2" | "METEO_3" | "METEO_13" => {
            if data.len() >= 50 {
                map.insert("Pt100_1".to_string(), json!(f32_from_regs(data[16], data[17])));
                map.insert("Pt100_2".to_string(), json!(f32_from_regs(data[18], data[19])));
                map.insert("Pt100_3".to_string(), json!(f32_from_regs(data[20], data[21])));
                map.insert("Pt100_4".to_string(), json!(f32_from_regs(data[22], data[23])));
                map.insert("Pt100_5".to_string(), json!(f32_from_regs(data[24], data[25])));
                map.insert("ResultCode_H".to_string(), json!(f32_from_regs(data[26], data[27])));
                let pyr_val = f32_from_regs(data[28], data[29]);
                map.insert("PYR001".to_string(), json!(pyr_val));
                map.insert("PYR002".to_string(), json!(pyr_val)); // Virtualizamos el inclinado
                map.insert("CEL001".to_string(), json!(f32_from_regs(data[34], data[35])));
                map.insert("CEL002".to_string(), json!(f32_from_regs(data[40], data[41])));
                map.insert("Batt_volt".to_string(), json!(f32_from_regs(data[46], data[47])));
                map.insert("Logger_Temp".to_string(), json!(f32_from_regs(data[48], data[49])));
            }
        },
        // 2. Perfil "Completa con Pluviómetro": METEO_1, METEO_5, METEO_8, METEO_14
        "METEO_1" | "METEO_5" | "METEO_8" | "METEO_14" => {
            if data.len() >= 74 {
                map.insert("WIND_SPEED".to_string(), json!(f32_from_regs(data[16], data[17])));
                map.insert("WIND_VANE".to_string(), json!(f32_from_regs(data[18], data[19])));
                map.insert("Pt100_1".to_string(), json!(f32_from_regs(data[20], data[21])));
                map.insert("Pt100_2".to_string(), json!(f32_from_regs(data[22], data[23])));
                map.insert("Pt100_3".to_string(), json!(f32_from_regs(data[24], data[25])));
                map.insert("Pt100_4".to_string(), json!(f32_from_regs(data[26], data[27])));
                map.insert("Pt100_5".to_string(), json!(f32_from_regs(data[28], data[29])));
                map.insert("lluvia_diaria".to_string(), json!(f32_from_regs(data[30], data[31])));
                map.insert("ResultCode_H".to_string(), json!(f32_from_regs(data[32], data[33])));
                map.insert("ResultCode_H2".to_string(), json!(f32_from_regs(data[34], data[35])));
                map.insert("PYR001".to_string(), json!(f32_from_regs(data[42], data[43])));
                map.insert("PYR002".to_string(), json!(f32_from_regs(data[48], data[49])));
                map.insert("CEL001".to_string(), json!(f32_from_regs(data[58], data[59])));
                map.insert("CEL002".to_string(), json!(f32_from_regs(data[64], data[65])));
                map.insert("Batt_volt".to_string(), json!(f32_from_regs(data[70], data[71])));
                map.insert("Logger_Temp".to_string(), json!(f32_from_regs(data[72], data[73])));
            }
        },
        // 3. Perfil "Completa Estándar": METEO_4, METEO_9
        "METEO_4" | "METEO_9" => {
            if data.len() >= 62 {
                map.insert("WIND_SPEED".to_string(), json!(f32_from_regs(data[16], data[17])));
                map.insert("WIND_VANE".to_string(), json!(f32_from_regs(data[18], data[19])));
                map.insert("Pt100_1".to_string(), json!(f32_from_regs(data[20], data[21])));
                map.insert("Pt100_2".to_string(), json!(f32_from_regs(data[22], data[23])));
                map.insert("Pt100_3".to_string(), json!(f32_from_regs(data[24], data[25])));
                map.insert("Pt100_4".to_string(), json!(f32_from_regs(data[26], data[27])));
                map.insert("Pt100_5".to_string(), json!(f32_from_regs(data[28], data[29])));
                map.insert("ResultCode_H".to_string(), json!(f32_from_regs(data[30], data[31])));
                map.insert("ResultCode_I".to_string(), json!(f32_from_regs(data[32], data[33])));
                map.insert("PYR001".to_string(), json!(f32_from_regs(data[34], data[35])));
                map.insert("PYR002".to_string(), json!(f32_from_regs(data[36], data[37])));
                map.insert("CEL001".to_string(), json!(f32_from_regs(data[46], data[47])));
                map.insert("CEL002".to_string(), json!(f32_from_regs(data[52], data[53])));
                map.insert("Batt_volt".to_string(), json!(f32_from_regs(data[58], data[59])));
                map.insert("Logger_Temp".to_string(), json!(f32_from_regs(data[60], data[61])));
            }
        },
        // 4. Perfil "Simple con Presión Barométrica": METEO_7, METEO_10, METEO_12
        "METEO_7" | "METEO_10" | "METEO_12" => {
            if data.len() >= 52 {
                map.insert("Pres_ATM".to_string(), json!(f32_from_regs(data[16], data[17])));
                map.insert("Pt100_1".to_string(), json!(f32_from_regs(data[18], data[19])));
                map.insert("Pt100_2".to_string(), json!(f32_from_regs(data[20], data[21])));
                map.insert("Pt100_3".to_string(), json!(f32_from_regs(data[22], data[23])));
                map.insert("Pt100_4".to_string(), json!(f32_from_regs(data[24], data[25])));
                map.insert("Pt100_5".to_string(), json!(f32_from_regs(data[26], data[27])));
                map.insert("ResultCode_H".to_string(), json!(f32_from_regs(data[28], data[29])));
                let pyr_val = f32_from_regs(data[30], data[31]);
                map.insert("PYR001".to_string(), json!(pyr_val));
                map.insert("PYR002".to_string(), json!(pyr_val)); // Virtualizamos el inclinado
                map.insert("CEL001".to_string(), json!(f32_from_regs(data[36], data[37])));
                map.insert("CEL002".to_string(), json!(f32_from_regs(data[42], data[43])));
                map.insert("Batt_volt".to_string(), json!(f32_from_regs(data[48], data[49])));
                map.insert("Logger_Temp".to_string(), json!(f32_from_regs(data[50], data[51])));
            }
        },
        // 5. Perfil "Completa con Albedo Simulado": METEO_11
        "METEO_11" => {
            if data.len() >= 72 {
                map.insert("WIND_SPEED".to_string(), json!(f32_from_regs(data[16], data[17])));
                map.insert("WIND_VANE".to_string(), json!(f32_from_regs(data[18], data[19])));
                map.insert("Pt100_1".to_string(), json!(f32_from_regs(data[20], data[21])));
                map.insert("Pt100_2".to_string(), json!(f32_from_regs(data[22], data[23])));
                map.insert("Pt100_3".to_string(), json!(f32_from_regs(data[24], data[25])));
                map.insert("Pt100_4".to_string(), json!(f32_from_regs(data[26], data[27])));
                map.insert("Pt100_5".to_string(), json!(f32_from_regs(data[28], data[29])));
                map.insert("ResultCode_H".to_string(), json!(f32_from_regs(data[30], data[31])));
                map.insert("ResultCode_I".to_string(), json!(f32_from_regs(data[32], data[33])));
                map.insert("Albedo".to_string(), json!(f32_from_regs(data[38], data[39])));
                map.insert("PYR001".to_string(), json!(f32_from_regs(data[40], data[41])));
                map.insert("PYR002".to_string(), json!(f32_from_regs(data[46], data[47])));
                map.insert("CEL001".to_string(), json!(f32_from_regs(data[56], data[57])));
                map.insert("CEL002".to_string(), json!(f32_from_regs(data[62], data[63])));
                map.insert("Batt_volt".to_string(), json!(f32_from_regs(data[68], data[69])));
                map.insert("Logger_Temp".to_string(), json!(f32_from_regs(data[70], data[71])));
            }
        },
        // 6. Perfil "Completa con Albedómetro Físico Doble": METEO_6
        "METEO_6" => {
            if data.len() >= 80 {
                map.insert("Pt100_1".to_string(), json!(f32_from_regs(data[20], data[21])));
                map.insert("Pt100_2".to_string(), json!(f32_from_regs(data[22], data[23])));
                map.insert("Pt100_3".to_string(), json!(f32_from_regs(data[24], data[25])));
                map.insert("Pt100_4".to_string(), json!(f32_from_regs(data[26], data[27])));
                map.insert("Pt100_5".to_string(), json!(f32_from_regs(data[28], data[29])));
                map.insert("ResultCode_H2".to_string(), json!(f32_from_regs(data[32], data[33])));
                map.insert("ResultCode_SUP".to_string(), json!(f32_from_regs(data[34], data[35])));
                map.insert("ResultCode_INF".to_string(), json!(f32_from_regs(data[36], data[37])));
                map.insert("Albedo".to_string(), json!(f32_from_regs(data[38], data[39])));
                map.insert("PYR002".to_string(), json!(f32_from_regs(data[46], data[47])));
                map.insert("PYRSUP".to_string(), json!(f32_from_regs(data[52], data[53])));
                map.insert("PYRINF".to_string(), json!(f32_from_regs(data[58], data[59])));
                map.insert("CEL001".to_string(), json!(f32_from_regs(data[64], data[65])));
                map.insert("CEL002".to_string(), json!(f32_from_regs(data[70], data[71])));
                map.insert("Batt_volt".to_string(), json!(f32_from_regs(data[76], data[77])));
                map.insert("Logger_Temp".to_string(), json!(f32_from_regs(data[78], data[79])));
            }
        },
        _ => {
            // General fallback
            if data.len() >= 50 {
                map.insert("Pt100_1".to_string(), json!(f32_from_regs(data[20], data[21])));
                map.insert("PYR001".to_string(), json!(f32_from_regs(data[42], data[43])));
                map.insert("PYR002".to_string(), json!(f32_from_regs(data[48], data[49])));
            }
        }
    }

    serde_json::Value::Object(map)
}



fn parse_scb(data: &[u16]) -> serde_json::Value {
    // Expected > 19 registers ideally (20 total: 13600-13619)
    if data.len() < 2 {
        return json!({"error": "insufficient_data", "len": data.len()});
    }

    // User Map:
    // 0: Temp (13600)
    // 1: Voltage (13601)
    // 2..19: String Currents (13602..13619)

    // We'll output raw values + scaled guesses
    let temp_raw = data[0];
    let voltage_raw = data[1];

    let mut currents = Vec::new();
    // Safely iterate 2..19 (upto data.len())
    // 18 strings means indices 2 through 19 inclusive (18 registers)
    for i in 2..20 {
        if i < data.len() {
            currents.push(data[i]);
        }
    }

    json!({
        "temp_raw": temp_raw,
        "voltage_raw": voltage_raw,
        "currents": currents
        // "temp_c": temp_raw as f64 / 10.0 ??
    })
}

fn parse_bits(data: &[u16]) -> serde_json::Value {
    // Just return as boolean array?
    json!({
        "data": data
    })
}

fn parse_18_strings(data: &[u16]) -> serde_json::Value {
    // Just return the raw array of 18 values
    // This handles both Negative Current and Deviation alarms
    json!({
        "values": data
    })
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn parses_scb_registers_without_applying_hidden_scaling() {
        let mut registers = vec![345, 1320];
        registers.extend([810_u16; 18]);

        let value = parse("scb", &registers, "PS1");
        assert_eq!(value["temp_raw"], 345);
        assert_eq!(value["voltage_raw"], 1320);
        assert_eq!(value["currents"].as_array().unwrap().len(), 18);
        assert_eq!(value["currents"][0], 810);
    }

    #[test]
    fn parses_tracker_position_from_field_verified_offset() {
        let mut registers = vec![0_u16; 123];
        registers[0] = (-4234_i16) as u16;
        registers[4] = 1750;
        registers[8] = (-1200_i16) as u16;
        registers[11] = 1;
        registers[12] = 2 | 256;

        let value = parse("tracker", &registers, "TRK_PS1");
        let first = &value["trackers"][0];
        assert_eq!(first["setpoint"], -4234);
        assert_eq!(first["position"], 1750);
        assert_eq!(first["manual_sp"], -1200);
        assert_eq!(first["mode"], 1);
        assert_eq!(first["alarms"]["encoder_error"], true);
        assert_eq!(first["alarms"]["motor_on_too_long"], true);
        assert_eq!(first["alarms"]["not_at_setpoint"], false);
    }

    #[test]
    fn tracker_parser_returns_only_complete_tracker_blocks() {
        let registers = vec![0_u16; 35];
        let value = parse("tracker", &registers, "TRK_PS1");
        assert_eq!(value["trackers"].as_array().unwrap().len(), 2);
    }
}
