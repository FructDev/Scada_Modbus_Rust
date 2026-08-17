use crate::core::config::{GatewayConfig, GroupConfig};
use crate::core::session::GatewaySession;
use crate::core::types::{Outcome, RequestJob};
use std::net::SocketAddr;
use std::str::FromStr;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration, Instant};

pub enum WorkerCommand {
    #[allow(dead_code)]
    Shutdown,
    // Escritura Modbus (FC06) — usada por el control manual de trackers.
    // El worker es el dueño único de la conexión, así que hay un solo "maestro" por PLC.
    WriteRegister {
        slave: u8,
        addr: u16,
        value: u16,
        resp: tokio::sync::oneshot::Sender<Result<(), String>>,
    },
}

struct GroupState {
    id: String,
    scan_rate_ms: u64,
    next_run: Instant,
}

pub struct GatewayWorker {
    pub config: GatewayConfig,
    pub session: GatewaySession,
    pub result_tx: mpsc::Sender<Outcome>,
    pub cmd_rx: mpsc::Receiver<WorkerCommand>,
    // Scheduler state
    groups: Vec<GroupState>,
}

impl GatewayWorker {
    pub fn new(
        config: GatewayConfig,
        defined_groups: Vec<GroupConfig>,
        result_tx: mpsc::Sender<Outcome>,
        cmd_rx: mpsc::Receiver<WorkerCommand>,
    ) -> Result<Self, String> {
        let addr_str = format!("{}:{}", config.ip, config.port);
        let addr =
            SocketAddr::from_str(&addr_str).map_err(|e| format!("Invalid address: {}", e))?;

        // Initialize session
        let session = GatewaySession::new(config.id.clone(), addr, config.limits.clone());

        // Initialize Group States
        // We only care about groups that actually have blocks on this gateway (or global groups?)
        // The detailed design says "slow_group", "fast_group", etc.
        // We map from defined_groups.
        let mut groups = Vec::new();
        let now = Instant::now();

        for g_def in defined_groups {
            // Check if this gateway has any block in this group?
            // Optimization: Only add group if used.
            let has_blocks = config
                .devices
                .iter()
                .any(|d| d.blocks.iter().any(|b| b.group_id == g_def.id));

            if has_blocks {
                groups.push(GroupState {
                    id: g_def.id,
                    scan_rate_ms: g_def.scan_rate_ms,
                    next_run: now, // Ready to run immediately
                });
            }
        }

        Ok(Self {
            config,
            session,
            result_tx,
            cmd_rx,
            groups,
        })
    }

    pub async fn run(&mut self) {
        println!("Worker started for {}", self.config.id);

        loop {
            // 1. Check commands (non-blocking) — incluye escrituras (control de trackers)
            while let Ok(cmd) = self.cmd_rx.try_recv() {
                match cmd {
                    WorkerCommand::Shutdown => {
                        println!("Worker {} shutting down", self.config.id);
                        return;
                    }
                    WorkerCommand::WriteRegister { slave, addr, value, resp } => {
                        let r = self.session.write_register(slave, addr, value).await;
                        let _ = resp.send(r);
                    }
                }
            }

            // 2. Scheduler Logic
            // Find the most urgent group (deadline passed by largest amount)
            let now = Instant::now();
            let mut best_group_idx: Option<usize> = None;
            let mut max_overdue = Duration::from_secs(0);

            // Simple Round-Robin or Priority?
            // Design says: "Deadline per group ... si un gateway está lento, el scheduler reduce el ritmo"
            // We look for groups where now >= next_run.
            // If multiple are ready, we could pick by priority (strict) or round-robin.
            // Let's pick the one that is "most overdue".

            for (i, g) in self.groups.iter().enumerate() {
                if now >= g.next_run {
                    let overdue = now.duration_since(g.next_run);
                    if best_group_idx.is_none() || overdue > max_overdue {
                        max_overdue = overdue;
                        best_group_idx = Some(i);
                    }
                }
            }

            if let Some(idx) = best_group_idx {
                // We have a group ready to run.
                // Execute ONE item from this group? Or the whole group?
                // Design says: "1 task que hace: toma next request... ejecuta... duerme min_gap... repite"
                // Usually "Poll Group" implies we scan all items in that group for this cycle?
                // Or we interleave items from different groups?
                // Ref 4.1: "slow_group: SCB_MAIN para 36 mids".
                // If we run all 36 mids, we might block "fast_group" for too long?
                // With "strict serialization", we process 1 request at a time.
                // Better approach: Queue all jobs from the group into a run-queue?
                // OR: Iterate devices in this group.

                // Let's implement: Run ONE cycle of this group (all devices).
                // BUT yield after each request to check commands/other groups?
                // No, "Serialización estricta". We can process the group item by item.
                // But if "fast_group" (1s) needs to run while "slow_group" (60s) is running?
                // We should probably interleave at request level.
                // BUT simpler for now: Run the group. update next_run.

                // Actually, to support "per_mid_spacing" and "min_gap", we need fine control.
                // Let's process the WHOLE group now, but respecting min_gap.

                let group_id = self.groups[idx].id.clone();

                // Collect jobs for this group
                let mut jobs = Vec::new();
                for dev in &self.config.devices {
                    for block in &dev.blocks {
                        if block.group_id == group_id {
                            jobs.push(RequestJob {
                                gateway_id: self.config.id.clone(),
                                mid: dev.mid,
                                block_id: block.id.clone(),
                                fc: block.fc,
                                addr: block.start_address,
                                len: block.quantity,
                            });
                        }
                    }
                }

                // Execute jobs
                for job in jobs {
                    // Atender comandos mid-burst (shutdown o escritura de control)
                    if let Ok(cmd) = self.cmd_rx.try_recv() {
                        match cmd {
                            WorkerCommand::Shutdown => return,
                            WorkerCommand::WriteRegister { slave, addr, value, resp } => {
                                let r = self.session.write_register(slave, addr, value).await;
                                let _ = resp.send(r);
                            }
                        }
                    }

                    // Execute
                    let outcome = self.session.execute(&job).await;

                    // --- FASE 3: OBSERVABILIDAD PROMETHEUS ---
                    // Registramos latencia
                    metrics::histogram!(
                        "scada_modbus_latency_ms",
                        "gateway" => self.config.id.clone(),
                        "mid" => job.mid.to_string()
                    )
                    .record(outcome.latency_ms as f64);

                    match outcome.quality {
                        crate::core::types::Quality::Good => {
                            metrics::counter!(
                                "scada_modbus_requests_total",
                                "gateway" => self.config.id.clone(),
                                "mid" => job.mid.to_string(),
                                "status" => "success"
                            )
                            .increment(1);
                        }
                        _ => {
                            metrics::counter!(
                                "scada_modbus_requests_total",
                                "gateway" => self.config.id.clone(),
                                "mid" => job.mid.to_string(),
                                "status" => "error",
                                "reason" => outcome.quality_reason.clone()
                            )
                            .increment(1);
                        }
                    }

                    // Send result
                    if let Err(e) = self.result_tx.send(outcome).await {
                        println!("Result receiver dropped: {}", e);
                        return;
                    }

                    // Enforce min_gap
                    sleep(Duration::from_millis(self.config.limits.min_gap_ms)).await;
                }

                // Update next_run
                let interval = Duration::from_millis(self.groups[idx].scan_rate_ms);
                self.groups[idx].next_run = Instant::now() + interval;

                tracing::info!(
                    gateway = %self.config.id,
                    group = %self.groups[idx].id,
                    "Scan cycle complete. Resting for {}s",
                    interval.as_secs()
                );
            } else {
                // Nothing to do. Sleep small amount or until next deadline.
                let mut min_wait = Duration::from_secs(1);
                for g in &self.groups {
                    if g.next_run > now {
                        let wait = g.next_run - now;
                        if wait < min_wait {
                            min_wait = wait;
                        }
                    }
                }
                // Sleep but listen for commands
                tokio::select! {
                    _ = sleep(min_wait) => {},
                    cmd = self.cmd_rx.recv() => {
                        match cmd {
                            Some(WorkerCommand::Shutdown) => {
                                tracing::info!("Worker {} shutting down", self.config.id);
                                break;
                            }
                            Some(WorkerCommand::WriteRegister { slave, addr, value, resp }) => {
                                let r = self.session.write_register(slave, addr, value).await;
                                let _ = resp.send(r);
                            }
                            None => {}
                        }
                    }
                }
            }
        }
    }
}
