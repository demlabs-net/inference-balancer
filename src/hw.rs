//! This host's hardware telemetry (CPU, memory, GPUs).

use super::*;

/// `hw_url` local provider: CPU/RAM from /proc and GPUs from nvidia-smi.
/// The previous sample is kept so CPU% is a delta, not a lifetime average.
static HW_CPU: Mutex<Option<(Instant, u64, u64)>> = Mutex::new(None);

fn read_cpu_percent() -> f64 {
    let Ok(text) = std::fs::read_to_string("/proc/stat") else {
        return 0.0;
    };
    let Some(line) = text.lines().next() else {
        return 0.0;
    };
    let values: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|v| v.parse().ok())
        .collect();
    if values.len() < 4 {
        return 0.0;
    }
    let idle = values[3] + values.get(4).copied().unwrap_or(0);
    let total: u64 = values.iter().sum();
    let now = Instant::now();
    let Ok(mut prev) = HW_CPU.lock() else {
        return 0.0;
    };
    let pct = match *prev {
        Some((at, old_total, old_idle)) if total > old_total && now > at => {
            let dt = (total - old_total) as f64;
            let di = idle.saturating_sub(old_idle) as f64;
            ((dt - di).max(0.0) / dt * 100.0).clamp(0.0, 100.0)
        }
        _ => 0.0,
    };
    *prev = Some((now, total, idle));
    pct
}

fn read_memory() -> (u64, u64) {
    let Ok(text) = std::fs::read_to_string("/proc/meminfo") else {
        return (0, 0);
    };
    let mut total = 0u64;
    let mut available = 0u64;
    for line in text.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let kb = value
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        match key {
            "MemTotal" => total = kb,
            "MemAvailable" => available = kb,
            _ => {}
        }
    }
    (total.saturating_sub(available) * 1024, total * 1024)
}

fn read_gpus() -> Vec<Value> {
    let output = std::process::Command::new("nvidia-smi")
        .args([
            "--query-gpu=index,name,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw",
            "--format=csv,noheader,nounits",
        ])
        .output();
    let Ok(output) = output else {
        return Vec::new();
    };
    if !output.status.success() {
        return Vec::new();
    }
    let mut gpus = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let fields: Vec<&str> = line.split(',').map(str::trim).collect();
        if fields.len() < 7 {
            continue;
        }
        let number = |s: &str| s.parse::<f64>().ok();
        gpus.push(json!({
            "index": fields[0].parse::<u64>().unwrap_or(0),
            "name": fields[1],
            "util": number(fields[2]),
            "mem_used": number(fields[3]).map(|v| (v * 1_048_576.0) as u64),
            "mem_total": number(fields[4]).map(|v| (v * 1_048_576.0) as u64),
            "temp": number(fields[5]),
            "power": number(fields[6]),
        }));
    }
    gpus
}

fn read_local_hw() -> Value {
    let (ram_used, ram_total) = read_memory();
    let cpu = read_cpu_percent();
    let gpus = read_gpus();
    let util: Vec<f64> = gpus
        .iter()
        .filter_map(|g| g.get("util").and_then(Value::as_f64))
        .collect();
    let temps: Vec<f64> = gpus
        .iter()
        .filter_map(|g| g.get("temp").and_then(Value::as_f64))
        .collect();
    let powers: Vec<f64> = gpus
        .iter()
        .filter_map(|g| g.get("power").and_then(Value::as_f64))
        .collect();
    let mem_used: u64 = gpus
        .iter()
        .filter_map(|g| g.get("mem_used").and_then(Value::as_u64))
        .sum();
    let mem_total: u64 = gpus
        .iter()
        .filter_map(|g| g.get("mem_total").and_then(Value::as_u64))
        .sum();
    json!({
        "cpu": cpu,
        "ram_used": ram_used,
        "ram_total": ram_total,
        "gpu_util": if util.is_empty() { 0.0 } else { util.iter().sum::<f64>() / util.len() as f64 },
        "gpu_temp": temps.iter().copied().fold(0.0f64, f64::max),
        "gpu_power": powers.iter().sum::<f64>(),
        "gpu_mem_used": mem_used,
        "gpu_mem_total": mem_total,
        "gpus": gpus,
        "skin_temp": Value::Null,
    })
}

pub(crate) async fn local_hw_handler() -> axum::Json<Value> {
    let value = tokio::task::spawn_blocking(read_local_hw)
        .await
        .unwrap_or_else(|_| json!({}));
    axum::Json(value)
}
