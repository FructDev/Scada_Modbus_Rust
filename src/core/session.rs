use crate::core::config::GatewayLimits;
use crate::core::types::{Outcome, Quality, RequestJob};
use std::net::SocketAddr;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio_modbus::client::tcp;
use tokio_modbus::client::{Context, Reader, Writer};
use tokio_modbus::prelude::*;

pub enum SessionState {
    Disconnected,
    Connecting,
    Connected(Context),
    Backoff(Instant), // Valid until Instant
}

pub struct GatewaySession {
    pub gateway_id: String,
    pub addr: SocketAddr,
    pub state: SessionState,
    pub limits: GatewayLimits,
    pub consecutive_errors: u32,
    pub last_connect_time: Option<Instant>, // Added for TTL
}

impl GatewaySession {
    pub fn new(gateway_id: String, addr: SocketAddr, limits: GatewayLimits) -> Self {
        Self {
            gateway_id,
            addr,
            state: SessionState::Disconnected,
            limits,
            consecutive_errors: 0,
            last_connect_time: None,
        }
    }

    /// Executes a request with retry logic (1 retry allowed)
    pub async fn execute(&mut self, job: &RequestJob) -> Outcome {
        let start_time = Instant::now();
        let max_attempts = 2; // 1 attempt + 1 retry

        for attempt in 1..=max_attempts {
            // 0. Check TTL (Rot Prevention) - Keep checking?
            if let Some(connected_at) = self.last_connect_time {
                if start_time.duration_since(connected_at) > Duration::from_secs(600) {
                    println!("TTL Expired for {}. Forcing Reconnect.", self.gateway_id);
                    self.disconnect();
                }
            }

            // 1. Ensure Connection
            if let Err(reason) = self.ensure_connected().await {
                // If we can't connect, retrying immediately is unlikely to help unless it was a transient handshake fail.
                // But ensure_connected already has some internal retry/backoff logic (or should).
                // Let's fail fast on connection error to avoid holding up the worker.
                return self.make_outcome(job, start_time, Quality::Offline, reason, None);
            }

            // Borrow ctx for this attempt
            // We must do this inside the loop because disconnect() invalidates it
            let ctx = match &mut self.state {
                SessionState::Connected(ctx) => ctx,
                _ => {
                    return self.make_outcome(
                        job,
                        start_time,
                        Quality::Offline,
                        "Lost Connection".to_string(),
                        None,
                    )
                }
            };

            // 2. Set Slave ID
            ctx.set_slave(tokio_modbus::Slave(job.mid));

            // 3. Perform Read with Timeout
            let timeout_duration = Duration::from_millis(self.limits.request_timeout_ms);

            // We need to define the future here to borrow ctx
            let read_future = async {
                match job.fc {
                    1 => ctx
                        .read_coils(job.addr, job.len)
                        .await
                        .map(|v| v.into_iter().map(|b| if b { 1 } else { 0 }).collect()),
                    2 => ctx
                        .read_discrete_inputs(job.addr, job.len)
                        .await
                        .map(|v| v.into_iter().map(|b| if b { 1 } else { 0 }).collect()),
                    3 => ctx.read_holding_registers(job.addr, job.len).await,
                    4 => ctx.read_input_registers(job.addr, job.len).await,
                    _ => Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "Unsupported FC",
                    )),
                }
            };

            let result = tokio::time::timeout(timeout_duration, read_future).await;

            // 4. Classify Result
            match result {
                Ok(Ok(data)) => {
                    self.consecutive_errors = 0;
                    let reason = if attempt > 1 {
                        "Recovered".to_string()
                    } else {
                        "OK".to_string()
                    };
                    if attempt > 1 {
                        println!("Retry Success for {} (MID {})", self.gateway_id, job.mid);
                    }
                    return self.make_outcome(job, start_time, Quality::Good, reason, Some(data));
                }
                Ok(Err(e)) => {
                    // Modbus/IO Error
                    println!(
                        "Attempt {}/{} failed for {} (MID {}): IO Error {}",
                        attempt, max_attempts, self.gateway_id, job.mid, e
                    );
                    self.handle_error(&e); // May disconnect

                    if attempt < max_attempts {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }

                    return self.make_outcome(
                        job,
                        start_time,
                        Quality::Bad,
                        format!("IO/Modbus: {}", e),
                        None,
                    );
                }
                Err(_) => {
                    // Tokio Timeout
                    println!(
                        "Attempt {}/{} failed for {} (MID {}): Timeout",
                        attempt, max_attempts, self.gateway_id, job.mid
                    );
                    self.handle_timeout(); // Inc errors
                    self.disconnect(); // FORCE DISCONNECT (Soft timeout failed)

                    if attempt < max_attempts {
                        // Wait a bit before retrying (needs reconnect now)
                        tokio::time::sleep(Duration::from_millis(500)).await; // Increased wait for reconnect
                        continue;
                    }

                    return self.make_outcome(
                        job,
                        start_time,
                        Quality::Bad,
                        "Timeout".to_string(),
                        None,
                    );
                }
            }
        }

        // Should be unreachable because loop returns or handles all cases
        self.make_outcome(
            job,
            start_time,
            Quality::Bad,
            "Retry Loop Failed".to_string(),
            None,
        )
    }

    /// Escribe un único Holding Register (FC06). Usado por el control manual de trackers.
    pub async fn write_register(&mut self, slave: u8, addr: u16, value: u16) -> Result<(), String> {
        if let Err(reason) = self.ensure_connected().await {
            return Err(reason);
        }
        let ctx = match &mut self.state {
            SessionState::Connected(ctx) => ctx,
            _ => return Err("Lost Connection".to_string()),
        };
        ctx.set_slave(tokio_modbus::Slave(slave));
        let timeout_duration = Duration::from_millis(self.limits.request_timeout_ms);
        let write_future = ctx.write_single_register(addr, value);
        match tokio::time::timeout(timeout_duration, write_future).await {
            Ok(Ok(_)) => {
                println!("Write OK {} addr={} val={}", self.gateway_id, addr, value);
                Ok(())
            }
            Ok(Err(e)) => {
                self.handle_error(&e);
                Err(format!("IO/Modbus: {}", e))
            }
            Err(_) => {
                self.disconnect();
                Err("Timeout".to_string())
            }
        }
    }

    pub fn disconnect(&mut self) {
        if let SessionState::Disconnected = self.state {
            return;
        }
        println!("Disconnecting {} due to error/timeout", self.gateway_id);
        self.state = SessionState::Disconnected;
    }

    async fn ensure_connected(&mut self) -> Result<(), String> {
        loop {
            match &mut self.state {
                SessionState::Connected(_) => return Ok(()),
                SessionState::Backoff(until) => {
                    if Instant::now() < *until {
                        return Err("In Backoff".to_string());
                    }
                    self.state = SessionState::Disconnected;
                }
                SessionState::Disconnected => {
                    self.connect().await?;
                }
                SessionState::Connecting => {
                    // Should not happen in single-threaded async flow unless re-entrant?
                    // But if it does, wait or fail.
                    self.state = SessionState::Disconnected;
                }
            }
        }
    }

    async fn connect(&mut self) -> Result<(), String> {
        self.state = SessionState::Connecting;
        let timeout = Duration::from_millis(self.limits.connect_timeout_ms);

        println!("Connecting to {} ({})", self.gateway_id, self.addr);

        // Custom Connect with NODELAY
        let connect_future = async {
            let stream = tokio::net::TcpStream::connect(self.addr).await?;
            stream.set_nodelay(true)?; // Disable Nagle for lower latency
            let ctx = tcp::attach(stream);
            Ok::<_, std::io::Error>(ctx)
        };

        let res = tokio::time::timeout(timeout, connect_future).await;

        match res {
            Ok(Ok(ctx)) => {
                self.state = SessionState::Connected(ctx);
                self.consecutive_errors = 0;
                self.last_connect_time = Some(Instant::now()); // Track time
                println!("Connected to {} (NoDelay=true)", self.gateway_id);
                Ok(())
            }
            Ok(Err(e)) => {
                self.trigger_backoff();
                Err(format!("Connect Error: {}", e))
            }
            Err(_) => {
                self.trigger_backoff();
                Err("Connect Timeout".to_string())
            }
        }
    }

    fn handle_error(&mut self, e: &std::io::Error) {
        // Inspect error kind.
        // If it's BrokenPipe, ConnectionReset, etc -> Force Disconnect.
        // If it's InvalidData (Modbus Exception) -> Maybe keep connection?
        // User rule: "No reconectar por cada error: reconectar solo cuando error de socket/protocolo"

        use std::io::ErrorKind;
        match e.kind() {
            ErrorKind::BrokenPipe
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected => {
                println!("Socket broken for {}: {}", self.gateway_id, e);
                self.state = SessionState::Disconnected;
            }
            _ => {
                // Logic error or Modbus exception wrapped in IO error?
                // tokio-modbus wraps exceptions.
                // We increment consecutive errors.
                self.consecutive_errors += 1;

                // 5.2 Retry logic: "Exception 4 ... no retry inmediato"
                // This function just updates state. The worker loop decides when to call again.
            }
        }
    }

    fn handle_timeout(&mut self) {
        // Timeout is frequent. Don't always disconnect.
        self.consecutive_errors += 1;
    }

    fn trigger_backoff(&mut self) {
        let wait = Duration::from_secs(5); // Fixed 5s backoff for now
        self.state = SessionState::Backoff(Instant::now() + wait);
    }

    fn make_outcome(
        &self,
        job: &RequestJob,
        start: Instant,
        quality: Quality,
        reason: String,
        data: Option<Vec<u16>>,
    ) -> Outcome {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let latency = start.elapsed().as_millis() as u64;

        Outcome {
            gateway_id: self.gateway_id.clone(),
            mid: job.mid,
            block_id: job.block_id.clone(),
            ts_sample: now, // Approx receive time
            ts_store: now,
            latency_ms: latency,
            quality,
            quality_reason: reason,
            raw_data: data,
        }
    }
}
