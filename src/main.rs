use std::sync::Arc;
use std::time::{Duration, Instant};
use crossterm::{
    event::{self, Event, DisableMouseCapture, EnableMouseCapture, KeyCode, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen}
};
use ratatui::{
    backend::{Backend, CrosstermBackend},
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Style, Modifier},
    text::{Span, Text, Spans},
    widgets::{Block, Borders, Paragraph, List, ListItem},
    Terminal, Frame,
};
use reqwest::{Client, Proxy};
use rusqlite::{Connection, params};
use serde_json::Value;
use tokio::sync::{Mutex, broadcast};
use tokio::task::JoinHandle;
use rustc_hash::FxHashSet;
use regex::Regex;
use rand::Rng;
use chrono::{DateTime, Utc};
use clap::Parser;
use humantime::parse_duration;

// Define log type enum
#[derive(Debug, Clone, PartialEq)]
enum LogType {
    Info,
    Warning,
    Error,
    Success,
    Debug,
}

// Define log structure
#[derive(Debug, Clone)]
struct Log {
    log_type: LogType,
    message: String,
    timestamp: DateTime<Utc>,
    worker_id: Option<usize>,
}

static INITIAL_VIDEO_ID: &str = "dQw4w9WgXcQ";
static API_KEY: &str = "AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8";
static USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";
static RETRY_LIMIT: usize = 3;
static REQUEST_DELAY_MS: u64 = 100;

// Command line arguments
#[derive(Parser, Debug)]
#[command(
    name = "ytid",
    about = "YouTube ID Scraper",
    long_about = "Scrapes YouTube video IDs from recommended videos and stores them in a database."
)]
struct Args {
    /// Number of worker threads to use
    #[arg(short, long, default_value_t = 12)]
    threads: usize,

    /// Batch size for database inserts
    #[arg(long, default_value_t = 1000)]
    batch_size: usize,

    /// Minimum IDs per request to continue
    #[arg(long, default_value_t = 5)]
    min_ids: usize,

    /// Proxy refresh interval (e.g., "15m", "1h", "900s")
    #[arg(long, default_value = "1h")]
    proxy_refresh: String,

    /// Minimum proxy pool size to maintain
    #[arg(long, default_value_t = 50)]
    proxy_min_pool: usize,

    /// Proxy age before rotation (e.g., "5m", "300s")
    #[arg(long, default_value = "5m")]
    proxy_age: String,

    /// Path to database file
    #[arg(long, default_value = "youtube.db")]
    db: String,
}

#[derive(Clone)]
struct Config {
    max_workers: usize,
    max_batch_size: usize,
    min_ids_per_request: usize,
    proxy_refresh_interval: Duration,
    proxy_min_pool: usize,
    proxy_min_age: Duration,
    db_path: String,
}

#[derive(Clone)]
struct WorkerStat {
    id: usize,
    current_id: String,
    total_collected: usize,
    new_in_cycle: usize,
    ids_per_second: f64,
    proxy: Option<String>,
    proxy_age: Option<Instant>,
    status: String,
    last_activity: Instant,
}

// Custom implementation of Default for WorkerStat
impl Default for WorkerStat {
    fn default() -> Self {
        Self {
            id: 0,
            current_id: String::new(),
            total_collected: 0,
            new_in_cycle: 0,
            ids_per_second: 0.0,
            proxy: None,
            proxy_age: None,
            status: "Initializing".to_string(),
            last_activity: Instant::now(),
        }
    }
}

#[derive(Clone)]
struct Stats {
    total_collected: usize,
    total_saved: usize,
    last_saved_count: usize,
    last_saved_time: Option<DateTime<Utc>>,
    start_time: DateTime<Utc>,
}

struct SharedState {
    db: Arc<Mutex<Connection>>,
    proxies: Arc<Mutex<Vec<String>>>,
    last_proxy_refresh: Arc<Mutex<Instant>>,
    seen_ids: Arc<Mutex<FxHashSet<String>>>,
    collected_ids: Arc<Mutex<Vec<String>>>,
    stats: Arc<Mutex<Stats>>,
    config: Arc<Mutex<Config>>,
    worker_stats: Arc<Mutex<Vec<WorkerStat>>>,
    logs: Arc<Mutex<Vec<Log>>>,
    max_logs: usize,
    log_filter: Arc<Mutex<LogFilter>>,
    show_keybinds: Arc<Mutex<bool>>,
    shutdown_tx: broadcast::Sender<()>,
    worker_control_tx: broadcast::Sender<WorkerControlCommand>,
    exit_tx: broadcast::Sender<()>,
    ui_exit_tx: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    ui_visible: Arc<Mutex<bool>>,
}

#[derive(Clone)]
enum WorkerControlCommand {
    ReloadAllWorkers,
    SetWorkerCount(usize), // Set absolute number of workers
}

#[derive(Clone, Copy, PartialEq)]
enum LogFilter {
    All,
    WarningsAndErrors,
    ErrorsOnly,
}

impl LogFilter {
    fn next(&self) -> Self {
        match self {
            LogFilter::All => LogFilter::WarningsAndErrors,
            LogFilter::WarningsAndErrors => LogFilter::ErrorsOnly,
            LogFilter::ErrorsOnly => LogFilter::All,
        }
    }
    
    fn prev(&self) -> Self {
        match self {
            LogFilter::All => LogFilter::ErrorsOnly,
            LogFilter::WarningsAndErrors => LogFilter::All,
            LogFilter::ErrorsOnly => LogFilter::WarningsAndErrors,
        }
    }
    
    fn matches(&self, log_type: &LogType) -> bool {
        match self {
            LogFilter::All => true,
            LogFilter::WarningsAndErrors => matches!(log_type, LogType::Warning | LogType::Error),
            LogFilter::ErrorsOnly => matches!(log_type, LogType::Error),
        }
    }
    
    fn display_name(&self) -> &'static str {
        match self {
            LogFilter::All => "All",
            LogFilter::WarningsAndErrors => "Warnings & Errors",
            LogFilter::ErrorsOnly => "Errors Only",
        }
    }
}

static BACKOFF_STEPS: &[u64] = &[1, 2, 3, 5, 8, 12, 16, 20, 25, 30];

#[derive(Clone)]
struct Backoff {
    idx: usize,
}

impl Backoff {
    fn new() -> Self {
        Backoff { idx: 0 }
    }

    fn reset(&mut self) {
        self.idx = 0;
    }

    fn next_delay(&mut self) -> Duration {
        let secs = BACKOFF_STEPS[self.idx.min(BACKOFF_STEPS.len().saturating_sub(1))];
        if self.idx + 1 < BACKOFF_STEPS.len() {
            self.idx += 1;
        }
        Duration::from_secs(secs)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Parse command line arguments
    let args = Args::parse();

    // Convert human-readable durations to Duration
    let proxy_refresh_interval = parse_duration(&args.proxy_refresh)
        .unwrap_or_else(|_| {
            eprintln!("Warning: Invalid proxy refresh interval format. Using default 15 minutes.");
            Duration::from_secs(900)
        });
    
    let proxy_min_age = parse_duration(&args.proxy_age)
        .unwrap_or_else(|_| {
            eprintln!("Warning: Invalid proxy age format. Using default 5 minutes.");
            Duration::from_secs(300)
        });

    let config = Config {
        max_workers: args.threads,
        max_batch_size: args.batch_size,
        min_ids_per_request: args.min_ids,
        proxy_refresh_interval,
        proxy_min_pool: args.proxy_min_pool,
        proxy_min_age,
        db_path: args.db,
    };

    // Log configuration
    println!("Starting YouTube ID Scraper with:");
    println!("  Workers: {}", config.max_workers);
    println!("  Batch size: {}", config.max_batch_size);
    println!("  Min IDs per request: {}", config.min_ids_per_request);
    println!("  Proxy refresh interval: {:?}", config.proxy_refresh_interval);
    println!("  Proxy minimum pool: {}", config.proxy_min_pool);
    println!("  Proxy age limit: {:?}", config.proxy_min_age);
    println!("  Database: {}", config.db_path);

    let db = setup_database(&config.db_path)?;
    let initial_total_saved = get_initial_saved_count(&db)?;
    println!("Database has {} IDs already", initial_total_saved);

    // Create a broadcast channel for shutdown signaling
    let (shutdown_tx, _) = broadcast::channel(1);

    // Create a channel for worker control
    let (worker_control_tx, _) = broadcast::channel::<WorkerControlCommand>(10);

    let shared_state = Arc::new(SharedState {
        db: Arc::new(Mutex::new(db)),
        proxies: Arc::new(Mutex::new(Vec::new())),
        last_proxy_refresh: Arc::new(Mutex::new(Instant::now())),
        seen_ids: Arc::new(Mutex::new(FxHashSet::default())),
        collected_ids: Arc::new(Mutex::new(Vec::new())),
        stats: Arc::new(Mutex::new(Stats {
            total_collected: 0,
            total_saved: initial_total_saved,
            last_saved_count: 0,
            last_saved_time: None,
            start_time: Utc::now(),
        })),
        config: Arc::new(Mutex::new(config.clone())),
        worker_stats: Arc::new(Mutex::new(
            (0..config.max_workers)
                .map(|i| WorkerStat {
                    id: i,
                    current_id: String::new(),
                    total_collected: 0,
                    new_in_cycle: 0,
                    ids_per_second: 0.0,
                    proxy: None,
                    proxy_age: None,
                    status: "Initializing".to_string(),
                    last_activity: Instant::now(),
                })
                .collect()
        )),
        logs: Arc::new(Mutex::new(Vec::new())),
        max_logs: 500, // Store up to 500 log entries
        log_filter: Arc::new(Mutex::new(LogFilter::All)),
        show_keybinds: Arc::new(Mutex::new(false)),
        shutdown_tx,
        worker_control_tx,
        exit_tx: broadcast::channel(1).0,
        ui_exit_tx: Arc::new(Mutex::new(None)),
        ui_visible: Arc::new(Mutex::new(false)),
    });

    fetch_proxies_internal(&shared_state).await;

    let proxy_maintainer = spawn_proxy_maintainer(shared_state.clone());
    let workers = spawn_workers(config.max_workers, shared_state.clone());
    
    log(&shared_state, LogType::Info, format!("Started with {} workers", config.max_workers), None).await;
    
    *shared_state.ui_visible.lock().await = true;
    let ui = spawn_ui(shared_state.clone()).await?;

    // Create a channel for application exit
    let (exit_tx, exit_rx) = tokio::sync::oneshot::channel::<()>();
    
    // Store the exit sender in shared state for UI access
    *shared_state.ui_exit_tx.lock().await = Some(exit_tx);

    // Create an Arc<Mutex<Vec>> to store workers so they can be shared
    let workers_arc = Arc::new(Mutex::new(workers));

    // Spawn a task to handle worker control commands
    {
        let shared_state_for_control = shared_state.clone();
        let workers_arc_for_control = workers_arc.clone();
        
    tokio::spawn(async move {
            let mut worker_control_rx = shared_state_for_control.worker_control_tx.subscribe();
            
            while let Ok(cmd) = worker_control_rx.recv().await {
                match cmd {
                    WorkerControlCommand::ReloadAllWorkers => {
                        log(&shared_state_for_control, LogType::Info, 
                            "Reloading all workers...".to_string(), 
                            None).await;
                        
                        // Lock the workers mutex to modify it
                        let mut workers = workers_arc_for_control.lock().await;
                        
                        // Abort all current workers
                        for handle in &*workers {
                            handle.abort();
                        }
                        
                        // Wait a moment for workers to shut down
            tokio::time::sleep(Duration::from_millis(100)).await;
                        
                        // Clear the workers vector
                        workers.clear();
                        
                        // Reset worker stats - now we don't need to fully reset these 
                        // as initialize_worker will handle it
                        {
                            let mut worker_stats = shared_state_for_control.worker_stats.lock().await;
                            for worker in worker_stats.iter_mut() {
                                worker.status = "Restarting".to_string();
                                worker.last_activity = Instant::now();
                                // No longer reset these as initialize_worker will handle it:
                                // - proxy
                                // - proxy_age
                                // - current_id
                                // - new_in_cycle
                            }
                        }
                        
                        // Spawn new workers
                        let worker_count = shared_state_for_control.worker_stats.lock().await.len();
                        for worker_id in 0..worker_count {
                            let worker_state = shared_state_for_control.clone();
                            workers.push(tokio::spawn(async move {
                                worker_thread(worker_id, worker_state).await
                            }));
                        }
                        
                        log(&shared_state_for_control, LogType::Success, 
                            format!("Reloaded {} workers", worker_count), 
                            None).await;
                    },
                    WorkerControlCommand::SetWorkerCount(new_count) => {
                        log(&shared_state_for_control, LogType::Info, format!("Setting worker count to {}", new_count), None).await;
                        
                        // Clamp new_count to a reasonable range (e.g., 1 to 256) to prevent issues.
                        let new_count = new_count.max(1).min(256);

                        // Update the config first
                        {
                            let mut config = shared_state_for_control.config.lock().await;
                            config.max_workers = new_count;
                        }
                        
                        let mut workers = workers_arc_for_control.lock().await;
                        let mut worker_stats = shared_state_for_control.worker_stats.lock().await;
                        
                        let current_workers = workers.len();

                        if new_count > current_workers {
                            // Add new workers
                            for i in current_workers..new_count {
                                let worker_state = shared_state_for_control.clone();
                                let new_worker_handle = tokio::spawn(async move {
                                    worker_thread(i, worker_state).await;
                                });
                                workers.push(new_worker_handle);
                                // Ensure worker_stats has an entry. worker_thread will fill details.
                                if i >= worker_stats.len() {
                                    worker_stats.push(WorkerStat { id: i, ..Default::default() });
                                }
                            }
                            log(&shared_state_for_control, LogType::Success, 
                                format!("Increased worker count to {}", new_count), None).await;
                        } else if new_count < current_workers {
                            // Remove excess workers
                            for _ in new_count..current_workers {
                                if let Some(handle) = workers.pop() {
                                    handle.abort();
                                }
                            }
                            worker_stats.truncate(new_count);
                            log(&shared_state_for_control, LogType::Warning, 
                                format!("Decreased worker count to {}", new_count), None).await;
                        } else {
                            log(&shared_state_for_control, LogType::Info, 
                                format!("Worker count is already {}", new_count), None).await;
                        }
                    }
                }
            }
        });
    }

    // Wait for exit signal from either Ctrl+C or UI 'q' press
    tokio::select! {
        _ = exit_rx => {}
    }

    // Get the workers back from the Arc<Mutex>
    let workers = {
        let mut w = workers_arc.lock().await;
        std::mem::take(&mut *w)
    };

    // Perform shutdown procedure with shared_state which is still valid
    shutdown(shared_state, workers, proxy_maintainer, ui).await;
    
    // Exit immediately after shutdown is complete
    std::process::exit(0);
}

async fn log(state: &Arc<SharedState>, log_type: LogType, message: String, worker_id: Option<usize>) {
    let current_time = Utc::now();
    let log_entry = Log {
        log_type: log_type.clone(),
        message: message.clone(),
        timestamp: current_time,
        worker_id,
    };
    
    {
        let mut logs = state.logs.lock().await;
        logs.push(log_entry);
        
        // Keep logs within max_logs limit
        if logs.len() > state.max_logs {
            logs.remove(0);
        }
    }
    
    // Fallback to console logging if UI is not visible
    let ui_is_visible = *state.ui_visible.lock().await;

    if !ui_is_visible {
        let time_str = current_time.format("%H:%M:%S");
        let worker_str = worker_id.map_or_else(|| "SYS".to_string(), |id| format!("W{:>2}", id + 1));
        let level_str = format!("{:?}", log_type).to_uppercase(); // Assuming LogType derives Debug
        
        let formatted_log = format!("[{}] [{}] [{}] {}", time_str, worker_str, level_str, message);

        match log_type {
            LogType::Error | LogType::Warning => eprintln!("{}", formatted_log),
            _ => println!("{}", formatted_log),
        }
    }
}

fn setup_database(db_path: &str) -> rusqlite::Result<Connection> {
    let conn = Connection::open(db_path)?;
    conn.execute(
        "CREATE TABLE IF NOT EXISTS videos (
            video_id TEXT PRIMARY KEY
        )",
        [],
    )?;
    Ok(conn)
}

fn get_initial_saved_count(conn: &Connection) -> rusqlite::Result<usize> {
    conn.query_row("SELECT COUNT(*) FROM videos", [], |row| row.get(0))
}

async fn fetch_proxies_internal(state: &Arc<SharedState>) {
    let sources = [
        "https://api.proxyscrape.com/v2/?request=getproxies&protocol=http",
        "https://api.proxyscrape.com/?request=displayproxies",
        "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/http.txt"
    ];
    log(state, LogType::Info, "Attempting to fetch proxies...".to_string(), None).await;

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    let mut proxies = Vec::new();
    for url in &sources {
        match client.get(*url).send().await {
            Ok(response) => {
                if response.status().is_success() {
                    match response.text().await {
                        Ok(text) => {
                            proxies.extend(text.lines().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()));
                        },
                        Err(e) => log(state, LogType::Error, format!("Failed to read text from {}: {}", url, e), None).await,
                    }
                } else {
                    log(state, LogType::Error, format!("Request to {} failed with status: {}", url, response.status()), None).await;
                }
            },
            Err(e) => log(state, LogType::Error, format!("Failed to fetch proxies from {}: {}", url, e), None).await,
        }
    }

    let valid_proxies: Vec<String> = proxies
        .into_iter()
        .filter(|p| p.split(':').count() == 2 && !p.contains('@'))
        .collect::<FxHashSet<_>>()
        .into_iter()
        .collect();

    {
        let mut state_proxies = state.proxies.lock().await;
        let mut last_refresh = state.last_proxy_refresh.lock().await;
        *state_proxies = valid_proxies;
        *last_refresh = Instant::now();
        log(state, LogType::Success, format!("Fetched {} valid proxies.", state_proxies.len()), None).await;
    }
}

fn spawn_proxy_maintainer(state: Arc<SharedState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        // Create a receiver for the shutdown signal
        let mut shutdown_rx = state.shutdown_tx.subscribe();
        
        loop {
            // Check for shutdown signal with timeout
            tokio::select! {
                _ = shutdown_rx.recv() => {
                    log(&state, LogType::Info, "Proxy maintainer received shutdown signal".to_string(), None).await;
                    break;
                }
                _ = async {
                    let needs_refresh = {
                        let proxies = state.proxies.lock().await;
                        let last_refresh = state.last_proxy_refresh.lock().await;
                        proxies.len() < state.config.lock().await.proxy_min_pool || last_refresh.elapsed() > state.config.lock().await.proxy_refresh_interval
                    };

                    if needs_refresh {
                        fetch_proxies_internal(&state).await;
                    }
                    
                    // Sleep with timeout to ensure responsive shutdown
                    let sleep_duration = if state.proxies.lock().await.len() < state.config.lock().await.proxy_min_pool {
                        Duration::from_secs(60)
                    } else {
                        state.config.lock().await.proxy_refresh_interval / 4
                    };
                    
                    tokio::time::sleep(sleep_duration).await;
                } => {}
            }
        }
        log(&state, LogType::Info, "Proxy maintainer stopped.".to_string(), None).await;
    })
}

fn spawn_workers(num_workers: usize, state: Arc<SharedState>) -> Vec<JoinHandle<()>> {
    (0..num_workers)
        .map(|worker_id| {
            let state = state.clone();
            tokio::spawn(async move { worker_thread(worker_id, state).await })
        })
        .collect()
}

async fn initialize_worker(worker_id: usize, state: &Arc<SharedState>, re: &Regex) -> (Client, Option<String>, String) {
    // Get a random video ID to start with
    let current_video_id = get_next_video_id(state).await;
    
    // Update the worker status
    update_worker_status(worker_id, state, "Initializing", None, Some(current_video_id.clone())).await;
    log(state, LogType::Info, format!("Worker {} initializing with ID: {}", worker_id + 1, current_video_id), Some(worker_id)).await;
    
    // Create a client with proxy if available
    update_worker_status(worker_id, state, "Creating client", None, Some(current_video_id.clone())).await;
    let (client, proxy_used) = create_client(state, worker_id).await;
    
    // Log proxy info
    if let Some(proxy) = &proxy_used {
        log(state, LogType::Info, format!("Worker {} using proxy: {}", worker_id + 1, proxy), Some(worker_id)).await;
    } else {
        log(state, LogType::Warning, format!("Worker {} using direct connection (no proxy)", worker_id + 1), Some(worker_id)).await;
    }
    
    // Update worker status with the initialization details
    {
        let mut stats_vec = state.worker_stats.lock().await;
        if let Some(worker_stat) = stats_vec.get_mut(worker_id) {
            worker_stat.current_id = current_video_id.clone();
            worker_stat.proxy = proxy_used.clone();
            // Initialize proxy_age when a proxy is set or confirmed
            if proxy_used.is_some() && worker_stat.proxy_age.is_none() {
                 worker_stat.proxy_age = Some(Instant::now());
            } else if proxy_used.is_none() {
                 worker_stat.proxy_age = None; // Clear age if no proxy
            }
            worker_stat.new_in_cycle = 0; // Reset new_in_cycle on initialization
            worker_stat.last_activity = Instant::now();
            worker_stat.status = "Ready".to_string();
        }
    }
    
    // Return the initialized components (without re)
    (client, proxy_used, current_video_id)
}

async fn worker_thread(worker_id: usize, state: Arc<SharedState>) {
    // Initialize worker stats if needed
    {
        let mut stats = state.worker_stats.lock().await;
        // If this worker_id is beyond the current size, we need to add a new entry
        if worker_id >= stats.len() {
            stats.push(WorkerStat {
                id: worker_id,
                current_id: String::new(),
                total_collected: 0,
                new_in_cycle: 0,
                ids_per_second: 0.0,
                proxy: None,
                proxy_age: None,
                status: "Starting".to_string(),
                last_activity: Instant::now(),
            });
        } else {
            // Otherwise, just update the existing entry
            stats[worker_id].status = "Starting".to_string();
            stats[worker_id].last_activity = Instant::now();
        }
    }

    let mut retries = 0;
    let mut shutdown_rx = state.shutdown_tx.subscribe();
    
    // Variables to track performance metrics
    let mut last_count_time = Instant::now();
    let mut last_total_collected = 0;
    
    // Initialize the regex once
    let re = Regex::new(r#"(?s)var ytInitialData\s*=\s*(\{.*?\});"#).expect("Invalid regex");
    
    // Initialize the worker, passing the regex
    let (mut client, mut current_proxy, mut current_video_id) = initialize_worker(worker_id, &state, &re).await;

    // Backoff state for retrying on errors
    let mut backoff = Backoff::new();

    loop {
        // Check for shutdown signal
        if let Ok(_) = shutdown_rx.try_recv() {
            update_worker_status(worker_id, &state, "Stopping", None, None).await;
            log(&state, LogType::Info, format!("Worker {} stopping", worker_id + 1), Some(worker_id)).await;
            break;
        }
        
        // Check if we need to reinitialize (proxy has changed)
        let needs_reinitialization = {
            let stats = state.worker_stats.lock().await;
            let worker_stat = &stats[worker_id];
            
            // Return true if the proxy has changed or if proxy age is too old
            worker_stat.proxy != current_proxy || 
            (worker_stat.proxy_age.is_some() && 
             worker_stat.proxy_age.unwrap().elapsed() >= state.config.lock().await.proxy_min_age)
        };
        
        // If proxy changed or reached age limit, reinitialize worker
        if needs_reinitialization {
            log(&state, LogType::Info, format!("Worker {} reinitializing (proxy change or age limit reached)", worker_id + 1), Some(worker_id)).await;
                
            // Reinitialize the worker completely, passing the regex
            (client, current_proxy, current_video_id) = initialize_worker(worker_id, &state, &re).await;
            // Reset backoff after reinitialization
            backoff.reset();
            
            // Reset metrics
            last_count_time = Instant::now();
            last_total_collected = {
                let stats = state.worker_stats.lock().await;
                stats[worker_id].total_collected
            };
            
            // Skip to the next iteration with the new initialization
            continue;
        }

        let mut fetched_ids = Vec::new();
        
        update_worker_status(worker_id, &state, "Fetching", None, Some(current_video_id.clone())).await;
        let mut continuation_token = match fetch_video_data(&client, &current_video_id, &re).await {
            Ok((ids, continuation)) => {
                update_worker_status(worker_id, &state, "Active", None, Some(current_video_id.clone())).await;
                process_ids(&state, ids.clone(), worker_id).await;
                fetched_ids.extend(ids.clone());
                retries = 0;
                backoff.reset();
                continuation
            },
            Err(e) => {
                let error_msg = format!("Error fetching data: {}", e);
                update_worker_status(worker_id, &state, "Error", Some(error_msg), Some(current_video_id.clone())).await;
                
                retries += 1;
                
                // If we've had multiple retries, consider reinitializing
                if retries >= RETRY_LIMIT / 2 {
                    log(&state, LogType::Warning, format!("Worker {} encountered multiple errors, reinitializing", worker_id + 1), Some(worker_id)).await;
                    
                    // Reinitialize the worker completely, passing the regex
                    (client, current_proxy, current_video_id) = initialize_worker(worker_id, &state, &re).await;
                    retries = 0;
                    backoff.reset();
                    
                    // Reset metrics
                    last_count_time = Instant::now();
                    last_total_collected = {
                        let stats = state.worker_stats.lock().await;
                        stats[worker_id].total_collected
                    };
                    
                    // Skip to the next iteration with the new initialization
                    continue;
                }
                
                let sleep_for = backoff.next_delay();
                log(&state, LogType::Warning, format!("Worker {} backing off for {}s after error (retry #{})", worker_id + 1, sleep_for.as_secs(), retries), Some(worker_id)).await;
                tokio::time::sleep(sleep_for).await;
                current_video_id = get_next_video_id(&state).await;
                continue;
            }
        };

        while let Some(ref token) = continuation_token {
            if let Ok(_) = shutdown_rx.try_recv() {
                log(&state, LogType::Info, format!("Worker {} received shutdown signal during continuation", worker_id + 1), Some(worker_id)).await;
                return;
            }

            match fetch_continuation(&client, token).await {
                Ok((continuation_ids, next_token)) => {
                    let num_new = continuation_ids.len();
                    process_ids(&state, continuation_ids.clone(), worker_id).await;
                    fetched_ids.extend(continuation_ids);
                    continuation_token = next_token;

                    if num_new < state.config.lock().await.min_ids_per_request || continuation_token.is_none() {
                        break;
                    }
                    retries = 0;
                    backoff.reset();
                    tokio::time::sleep(Duration::from_millis(REQUEST_DELAY_MS)).await;
                },
                Err(e) => {
                    let error_msg = format!("Error fetching continuation: {}", e);
                    log(&state, LogType::Error, error_msg, Some(worker_id)).await;
                    retries += 1;
                    let sleep_for = backoff.next_delay();
                    log(&state, LogType::Warning, format!("Worker {} backing off for {}s after continuation error (retry #{})", worker_id + 1, sleep_for.as_secs(), retries), Some(worker_id)).await;
                    tokio::time::sleep(sleep_for).await;
                    if retries >= RETRY_LIMIT {
                        break;
                    }
                }
            }
        }
        
        // Update performance metrics
        {
            let mut stats_vec = state.worker_stats.lock().await;
            if let Some(worker_stat) = stats_vec.get_mut(worker_id) {
                let elapsed = last_count_time.elapsed().as_secs_f64();
                let current_total = worker_stat.total_collected;
                
                // Only update if we have at least 1 second of data
                if elapsed >= 1.0 {
                    let ids_collected = current_total.saturating_sub(last_total_collected);
                    worker_stat.ids_per_second = ids_collected as f64 / elapsed;
                    
                    // Reset for next cycle
                    last_count_time = Instant::now();
                    last_total_collected = current_total;
                }
                
                // If we're not finding new IDs, consider reinitializing
                if worker_stat.new_in_cycle == 0 && elapsed > 60.0 {
                    log(&state, LogType::Warning, 
                        format!("Worker {} found no new IDs in the last minute, will reinitialize on next cycle", worker_id + 1), 
                        Some(worker_id)).await;
                    
                    // Force a reinitialization on the next loop iteration
                    worker_stat.proxy_age = Some(Instant::now() - state.config.lock().await.proxy_min_age - Duration::from_secs(10));
                }
            }
        }

        current_video_id = if !fetched_ids.is_empty() {
            let mut rng = rand::rng();
            let random_index = rng.random_range(0..fetched_ids.len());
            fetched_ids[random_index].clone()
        } else {
            get_next_video_id(&state).await
        };

        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    log(&state, LogType::Info, format!("Worker {} stopped.", worker_id + 1), Some(worker_id)).await;
}

async fn get_proxy(state: &Arc<SharedState>) -> Option<String> {
    let mut proxies = state.proxies.lock().await;
    if proxies.is_empty() {
        None
    } else {
        let mut rng = rand::rng();
        let index = rng.random_range(0..proxies.len());
        Some(proxies.remove(index))
    }
}

async fn create_client(state: &Arc<SharedState>, worker_id: usize) -> (Client, Option<String>) {
    let proxy_str = {
        let mut stats = state.worker_stats.lock().await;
        let worker_stat = &mut stats[worker_id];

        if let Some(age) = worker_stat.proxy_age {
            if age.elapsed() >= state.config.lock().await.proxy_min_age {
                // Force proxy change by clearing it
                worker_stat.proxy = None;
                worker_stat.proxy_age = None;
                log(state, LogType::Info, format!("Worker {} proxy reached age limit, rotating proxy", worker_id + 1), Some(worker_id)).await;
            }
        }

        if worker_stat.proxy.is_none() {
            if let Some(new_proxy) = get_proxy(state).await {
                worker_stat.proxy = Some(new_proxy.clone());
                worker_stat.proxy_age = Some(Instant::now());
            } else {
                worker_stat.proxy = None;
                worker_stat.proxy_age = None;
            }
        }
        worker_stat.proxy.clone()
    };

    let mut builder = reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .timeout(Duration::from_secs(10));

    if let Some(ref p_str) = proxy_str {
        if let Ok(proxy) = Proxy::http(format!("http://{}", p_str))
            .or_else(|_| Proxy::https(format!("https://{}", p_str)))
        {
            builder = builder.proxy(proxy);
        } else {
            eprintln!("Worker {}: Failed to create proxy object for {}", worker_id, p_str);
        }
    }

    (builder.build().unwrap(), proxy_str)
}

async fn fetch_video_data(client: &Client, video_id: &str, re: &Regex) -> Result<(Vec<String>, Option<String>), reqwest::Error> {
    let response = client.get(&format!("https://www.youtube.com/watch?v={}", video_id))
        .send()
        .await?;

    if !response.status().is_success() {
        return Err(reqwest::Error::from(response.error_for_status().unwrap_err()));
    }

    let html = response.text().await?;
    let caps = re.captures(&html).and_then(|c| c.get(1));
    let json_str = match caps {
        Some(m) => m.as_str(),
        None => return Ok((Vec::new(), None)),
    };

    let data: Value = serde_json::from_str(json_str).unwrap_or_default();
    let items = data["contents"]["twoColumnWatchNextResults"]["secondaryResults"]["secondaryResults"]["results"]
        .as_array()
        .map(|arr| arr.as_slice())
        .unwrap_or(&[]);

    let (mut ids, continuation) = process_items(items);
    ids.dedup();
    Ok((ids, continuation))
}

async fn fetch_continuation(client: &Client, token: &str) -> Result<(Vec<String>, Option<String>), reqwest::Error> {
    let url = format!("https://www.youtube.com/youtubei/v1/next?key={}", API_KEY);

    let payload = serde_json::json!({
        "context": {
            "client": {
                "clientName": "WEB",
                "clientVersion": "2.20240430.00.00",
                "hl": "en",
                "gl": "US",
                "utcOffsetMinutes": 0
            }
        },
        "continuation": token
    });

    let response = client.post(&url)
        .json(&payload)
        .send()
        .await?;

    if !response.status().is_success() {
        return Err(reqwest::Error::from(response.error_for_status().unwrap_err()));
    }

    let data: Value = response.json().await?;
    let empty_vec: Vec<Value> = Vec::new();
    let mut ids = Vec::new();
    let mut next_continuation_token: Option<String> = None;

    for endpoint in data["onResponseReceivedEndpoints"].as_array().unwrap_or(&empty_vec) {
        if let Some(items) = endpoint["appendContinuationItemsAction"]["continuationItems"].as_array() {
            let (mut new_ids, continuation_from_items) = process_items(items);
            ids.append(&mut new_ids);
            if continuation_from_items.is_some() {
                next_continuation_token = continuation_from_items;
            }
        }
        // Some responses use reloadContinuationItemsCommand instead of appendContinuationItemsAction
        if let Some(items) = endpoint["reloadContinuationItemsCommand"]["continuationItems"].as_array() {
            let (mut new_ids, continuation_from_items) = process_items(items);
            ids.append(&mut new_ids);
            if continuation_from_items.is_some() {
                next_continuation_token = continuation_from_items;
            }
        }
    }
    // Some responses use onResponseReceivedActions instead of onResponseReceivedEndpoints
    for action in data["onResponseReceivedActions"].as_array().unwrap_or(&empty_vec) {
        if let Some(items) = action["appendContinuationItemsAction"]["continuationItems"].as_array() {
            let (mut new_ids, continuation_from_items) = process_items(items);
            ids.append(&mut new_ids);
            if continuation_from_items.is_some() {
                next_continuation_token = continuation_from_items;
            }
        }
        if let Some(items) = action["reloadContinuationItemsCommand"]["continuationItems"].as_array() {
            let (mut new_ids, continuation_from_items) = process_items(items);
            ids.append(&mut new_ids);
            if continuation_from_items.is_some() {
                next_continuation_token = continuation_from_items;
            }
        }
    }
    ids.dedup();
    Ok((ids, next_continuation_token))
}

fn process_items(items: &[Value]) -> (Vec<String>, Option<String>) {
    fn collect_from_value(v: &Value, ids: &mut Vec<String>, continuation: &mut Option<String>) {
        // Continuation tokens in common shapes
        if continuation.is_none() {
            if let Some(token) = v.pointer("/continuationItemRenderer/continuationEndpoint/continuationCommand/token").and_then(|x| x.as_str()) {
                *continuation = Some(token.to_string());
            } else if let Some(token) = v.pointer("/continuationItemRenderer/continuationEndpoint/nextContinuationData/continuation").and_then(|x| x.as_str()) {
                *continuation = Some(token.to_string());
            }
        }

        // Collect video IDs from known locations
        if let Some(vid) = v.pointer("/lockupViewModel/contentId").and_then(|x| x.as_str()) {
            ids.push(vid.to_string());
        }
        if let Some(vid) = v.pointer("/compactVideoRenderer/videoId").and_then(|x| x.as_str()) {
            ids.push(vid.to_string());
        }
        if let Some(vid) = v.pointer("/richItemRenderer/content/videoRenderer/videoId").and_then(|x| x.as_str()) {
            ids.push(vid.to_string());
        }
        if let Some(vid) = v.pointer("/videoRenderer/videoId").and_then(|x| x.as_str()) {
            ids.push(vid.to_string());
        }
        if let Some(vid) = v.pointer("/playlistVideoRenderer/videoId").and_then(|x| x.as_str()) {
            ids.push(vid.to_string());
        }
        if let Some(vid) = v.pointer("/gridVideoRenderer/videoId").and_then(|x| x.as_str()) {
            ids.push(vid.to_string());
        }
        if let Some(vid) = v.pointer("/reelItemRenderer/videoId").and_then(|x| x.as_str()) {
            ids.push(vid.to_string());
        }

        match v {
            Value::Array(arr) => {
                for child in arr {
                    collect_from_value(child, ids, continuation);
                }
            }
            Value::Object(map) => {
                for child in map.values() {
                    collect_from_value(child, ids, continuation);
                }
            }
            _ => {}
        }
    }

    let mut ids = Vec::new();
    let mut continuation: Option<String> = None;
    for item in items {
        collect_from_value(item, &mut ids, &mut continuation);
    }
    (ids, continuation)
}

async fn process_ids(state: &Arc<SharedState>, ids: Vec<String>, worker_id: usize) {
    if ids.is_empty() { return; }

    let mut new_unique_count = 0;
    let mut ids_to_save = Vec::new();

    {
        let mut seen = state.seen_ids.lock().await;
        let mut collected = state.collected_ids.lock().await;
        let mut global_stats = state.stats.lock().await;

        for id in ids {
            if seen.insert(id.clone()) {
                collected.push(id);
                global_stats.total_collected += 1;
                new_unique_count += 1;
            }
        }

        {
            let mut worker_stats_vec = state.worker_stats.lock().await;
            if let Some(worker_stat) = worker_stats_vec.get_mut(worker_id) {
                worker_stat.total_collected += new_unique_count;
                worker_stat.new_in_cycle += new_unique_count;
            }
        }

        if collected.len() >= state.config.lock().await.max_batch_size {
            ids_to_save = std::mem::take(&mut *collected);
        }
    }

    if !ids_to_save.is_empty() {
        let saved_count = save_batch(&state.db, ids_to_save).await;
        if saved_count > 0 {
            let mut global_stats = state.stats.lock().await;
            global_stats.total_saved += saved_count;
            global_stats.last_saved_count = saved_count;
            global_stats.last_saved_time = Some(Utc::now());
        }
    }
}

async fn save_batch(db: &Arc<Mutex<Connection>>, ids: Vec<String>) -> usize {
    let conn = db.lock().await;
    match conn.execute_batch("BEGIN;") {
        Ok(_) => (),
        Err(e) => {
            eprintln!("Failed to begin transaction: {}", e);
            return 0;
        }
    }

    let mut changes = 0;
    for id_chunk in ids.chunks(100) {
        let mut stmt = match conn.prepare_cached("INSERT OR IGNORE INTO videos (video_id) VALUES (?)") {
            Ok(s) => s,
            Err(e) => {
                eprintln!("Failed to prepare statement: {}", e);
                break;
            }
        };
        for id in id_chunk {
            match stmt.execute(params![id]) {
                Ok(count) => changes += count,
                Err(e) => eprintln!("Failed to insert ID {}: {}", id, e),
            }
        }
    }

    let sql = if changes > 0 { "COMMIT;" } else { "ROLLBACK;" };
    match conn.execute_batch(sql) {
        Ok(_) => (),
        Err(e) => eprintln!("Failed to {}: {}", if changes > 0 { "commit" } else { "rollback" }, e),
    }

    changes
}

async fn get_next_video_id(state: &Arc<SharedState>) -> String {
    let db = state.db.lock().await;
    db.query_row(
        "SELECT video_id FROM videos ORDER BY RANDOM() LIMIT 1",
        [],
        |row| row.get(0),
    ).unwrap_or_else(|_| INITIAL_VIDEO_ID.to_string())
}

async fn trigger_app_shutdown(state: &Arc<SharedState>, trigger_key_info: &str) {
    log(&state, LogType::Info, format!("{} pressed, shutting down...", trigger_key_info), None).await;
    // Send shutdown signal to all tasks
    let _ = state.shutdown_tx.send(());
    
    // Send the UI exit signal to allow the main function to proceed to full shutdown
    if let Some(exit_tx) = state.ui_exit_tx.lock().await.take() {
        let _ = exit_tx.send(());
    }
}

async fn handle_keyboard_input(
    key: KeyCode,
    modifiers: KeyModifiers,
    state: &Arc<SharedState>,
    scroll_offset: &mut usize
) -> Option<bool> { // Returns Some(true) if we should exit the UI loop
    match (key, modifiers) {
        // Trigger shutdown if 'q' is pressed
        (KeyCode::Char('q'), _) => {
            trigger_app_shutdown(state, "'q'").await;
            return Some(true); // Signal UI loop to exit
        },
        // Also handle Ctrl+C the same way as 'q'
        (KeyCode::Char('c'), KeyModifiers::CONTROL) => {
            trigger_app_shutdown(state, "Ctrl+C").await;
            return Some(true); // Signal UI loop to exit
        },
        // Increase workers with Ctrl+J or Ctrl+Down
        (KeyCode::Char('j'), KeyModifiers::CONTROL) | (KeyCode::Down, KeyModifiers::CONTROL) => {
            log(&state, LogType::Info, "Increasing worker count".to_string(), None).await;
            // Get current target worker count from config
            let current_target_count = state.config.lock().await.max_workers;
            // Send the command to set worker count
            let _ = state.worker_control_tx.send(WorkerControlCommand::SetWorkerCount(current_target_count + 1));
        },
        // Decrease workers with Ctrl+K or Ctrl+Up
        (KeyCode::Char('k'), KeyModifiers::CONTROL) | (KeyCode::Up, KeyModifiers::CONTROL) => {
            // Get current target worker count from config
            let current_target_count = state.config.lock().await.max_workers;
            
            if current_target_count > 1 {
                log(&state, LogType::Info, "Decreasing worker count".to_string(), None).await;
                // Send the command to set worker count
                let _ = state.worker_control_tx.send(WorkerControlCommand::SetWorkerCount(current_target_count - 1));
            } else {
                log(&state, LogType::Warning, "Cannot decrease workers below 1".to_string(), None).await;
            }
        },
        // Reload all workers with Ctrl+R
        (KeyCode::Char('r'), KeyModifiers::CONTROL) => {
            log(&state, LogType::Info, "Reloading all workers".to_string(), None).await;
            let _ = state.worker_control_tx.send(WorkerControlCommand::ReloadAllWorkers);
        },
        // Scroll up 
        (KeyCode::Up, _) | (KeyCode::Char('k'), _) => {
            if *scroll_offset > 0 {
                *scroll_offset -= 1;
            }
        },
        // Scroll down
        (KeyCode::Down, _) | (KeyCode::Char('j'), _) => {
            // Limit will be checked in the rendering
            *scroll_offset += 1;
        },
        // Page up - scroll 10 lines
        (KeyCode::PageUp, _) => {
            if *scroll_offset >= 10 {
                *scroll_offset -= 10;
            } else {
                *scroll_offset = 0;
            }
        },
        // Page down - scroll 10 lines
        (KeyCode::PageDown, _) => {
            *scroll_offset += 10;
        },
        // Home - go to top
        (KeyCode::Home, _) => {
            *scroll_offset = 0;
        },
        // End - go to bottom
        (KeyCode::End, _) => {
            // This will be limited by worker count in the render function
            *scroll_offset = usize::MAX;
        },
        // Handle key events for log filtering
        (KeyCode::Left, _) | (KeyCode::Char('h'), _) => {
            let mut filter = state.log_filter.lock().await;
            *filter = filter.prev();
            log(&state, LogType::Info, format!("Log filter: {}", filter.display_name()), None).await;
        },
        (KeyCode::Right, _) | (KeyCode::Char('l'), _) => {
            let mut filter = state.log_filter.lock().await;
            *filter = filter.next();
            log(&state, LogType::Info, format!("Log filter: {}", filter.display_name()), None).await;
        },
        // Toggle keybinds panel with '?'
        (KeyCode::Char('?'), _) => {
            let mut show_keybinds = state.show_keybinds.lock().await;
            *show_keybinds = !*show_keybinds;
            log(&state, LogType::Info, format!("Toggled keybinds panel: {}", if *show_keybinds { "shown" } else { "hidden" }), None).await;
        },
        _ => {}
    }
    
    None // Don't exit the UI loop
}

async fn spawn_ui(state: Arc<SharedState>) -> Result<JoinHandle<()>, Box<dyn std::error::Error>> {
    // Setup terminal UI
    crossterm::terminal::enable_raw_mode()?;
    let mut stdout = std::io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    Ok(tokio::spawn(async move {
        let tick_rate = Duration::from_millis(250);
        let mut last_tick = Instant::now();
        let anim_chars = ['⣾','⣽','⣻','⢿','⡿','⣟','⣯','⣷'];
        let mut anim_index = 0;
        let mut scroll_offset = 0;
        
        // Create a receiver for the shutdown signal
        let mut shutdown_rx = state.shutdown_tx.subscribe();

        loop {
            // Check for shutdown with timeout
            tokio::select! {
                _ = shutdown_rx.recv() => {
                    break;
                }
                _ = async {
                    let current_instant = Instant::now();
                    let timeout = tick_rate.checked_sub(current_instant.duration_since(last_tick)).unwrap_or_else(|| Duration::from_secs(0));

                    if crossterm::event::poll(timeout).unwrap_or(false) {
                        if let Event::Key(key) = event::read().unwrap() {
                            // Handle keyboard input
                            if let Some(true) = handle_keyboard_input(key.code, key.modifiers, &state, &mut scroll_offset).await {
                                    return;
                            }
                        }
                    }

                    if current_instant.duration_since(last_tick) >= tick_rate {
                        let stats = state.stats.lock().await.clone();
                        let proxy_count = state.proxies.lock().await.len();
                        let worker_stats_vec = state.worker_stats.lock().await.clone();
                        let logs = state.logs.lock().await.clone();
                        let config = state.config.lock().await.clone();
                        let log_filter = state.log_filter.lock().await.clone();
                        let show_keybinds = state.show_keybinds.lock().await.clone();

                        terminal.draw(|f| {
                            draw_ui(f, &stats, proxy_count, &worker_stats_vec, &config, 
                                    anim_chars, anim_index, scroll_offset, &logs, &log_filter, show_keybinds);
                        }).unwrap();

                        anim_index = (anim_index + 1) % anim_chars.len();
                        last_tick = current_instant;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                } => { }
            }
        }

        // Clean up terminal
        crossterm::terminal::disable_raw_mode().unwrap();
        execute!(
            terminal.backend_mut(),
            LeaveAlternateScreen,
            DisableMouseCapture
        ).unwrap();
        terminal.show_cursor().unwrap();
        *state.ui_visible.lock().await = false;
        log(&state, LogType::Info, "UI stopped.".to_string(), None).await;
    }))
}

fn draw_keybind_list<B: Backend>(
    f: &mut Frame<B>,
    area: Rect,
) {
    let keybinds_block = Block::default()
        .title(" Keybinds (? to hide) ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Magenta))
        .border_type(ratatui::widgets::BorderType::Rounded);
    
    // Render the block
    f.render_widget(keybinds_block.clone(), area);
    
    // Use the inner area for content
    let inner_area = keybinds_block.inner(area);
    
    // Create keybind lines with multi-color formatting and aligned separators
    let keybind_lines = vec![
        Spans::from(vec![
            Span::styled("j/k ↑/↓           ", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
            Span::styled("│ ", Style::default().fg(Color::DarkGray)),
            Span::styled("Scroll the workers list", Style::default().fg(Color::Magenta)),
        ]),
        Spans::from(vec![
            Span::styled("h/l ←/→           ", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
            Span::styled("│ ", Style::default().fg(Color::DarkGray)),
            Span::styled("Change which logs are visible", Style::default().fg(Color::Magenta)),
        ]),
        Spans::from(vec![
            Span::styled("CTRL+j/k CTRL+↑/↓ ", Style::default().fg(Color::Green).add_modifier(Modifier::BOLD)),
            Span::styled("│ ", Style::default().fg(Color::DarkGray)),
            Span::styled("Adjust worker count", Style::default().fg(Color::Magenta)),
        ]),
        Spans::from(vec![
            Span::styled("CTRL+r            ", Style::default().fg(Color::Green).add_modifier(Modifier::BOLD)),
            Span::styled("│ ", Style::default().fg(Color::DarkGray)),
            Span::styled("Reload all workers", Style::default().fg(Color::Magenta)),
        ]),
        Spans::from(vec![
            Span::styled("q CTRL+c          ", Style::default().fg(Color::Red).add_modifier(Modifier::BOLD)),
            Span::styled("│ ", Style::default().fg(Color::DarkGray)),
            Span::styled("Exit application", Style::default().fg(Color::Magenta)),
        ]),
        Spans::from(vec![
            Span::styled("?                 ", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::styled("│ ", Style::default().fg(Color::DarkGray)),
            Span::styled("Toggle this keybinds panel", Style::default().fg(Color::Magenta)),
        ]),
    ];
    
    let keybinds_paragraph = Paragraph::new(Text::from(keybind_lines));
    
    f.render_widget(keybinds_paragraph, inner_area);
}

fn draw_ui<B: Backend>(
    f: &mut Frame<B>,
    stats: &Stats,
    proxy_count: usize,
    worker_stats_vec: &[WorkerStat],
    config: &Config,
    anim_chars: [char; 8],
    anim_index: usize,
    scroll_offset: usize,
    logs: &[Log],
    log_filter: &LogFilter,
    show_keybinds: bool,
) {
    let size = f.size();
    
    // Create the layout constraints based on whether keybinds are shown
    let mut constraints = vec![
        Constraint::Length(7), // Stats area always present
    ];
    
    // Add keybinds panel if enabled (height 8 = 6 lines of keybinds + 2 for borders)
    if show_keybinds {
        constraints.push(Constraint::Length(8));
    }
    
    // Calculate remaining space after stats (and keybinds if shown)
    let header_height = if show_keybinds { 15 } else { 7 };
    let available_height = size.height.saturating_sub(header_height);
    
    // Calculate how many rows we need for workers (1 row per worker + 2 for borders)
    let workers_height = worker_stats_vec.len() as u16 + 2;
    
    // Ensure logs always have at least 5 rows (3 for content + 2 for borders)
    let logs_min_height = 5;
    
    // Calculate worker section height, leaving minimum space for logs
    let max_worker_height = available_height.saturating_sub(logs_min_height);
    let worker_height = workers_height.min(max_worker_height);
    
    // Calculate log section height - all remaining space
    let logs_height = available_height.saturating_sub(worker_height);
    
    // Add worker and log constraints
    constraints.push(Constraint::Length(worker_height));
    constraints.push(Constraint::Length(logs_height)); 
    
    // Create layout
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .margin(0)
        .constraints(constraints)
        .split(size);
    
    // Draw stats section
    draw_stats(f, chunks[0], stats, proxy_count, config, anim_chars[anim_index]);
    
    let mut current_chunk_index = 1;
    if show_keybinds {
        draw_keybind_list(f, chunks[current_chunk_index]);
        current_chunk_index += 1;
    }
    
    draw_worker_list(f, chunks[current_chunk_index], worker_stats_vec, anim_chars, anim_index, scroll_offset);
    current_chunk_index +=1;
    
    let max_logs_to_show = (chunks[current_chunk_index].height as usize).saturating_sub(2);
    draw_logs_section(f, chunks[current_chunk_index], logs, max_logs_to_show, log_filter);
}

fn draw_stats<B: Backend>(
    f: &mut Frame<B>,
    area: Rect,
    stats: &Stats,
    proxy_count: usize,
    config: &Config,
    anim_char: char,
) {
    let title = format!(" {} YouTube ID Scraper ", anim_char);
    
    let global_block = Block::default()
        .title(title)
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::LightCyan))
        .border_type(ratatui::widgets::BorderType::Rounded);
    
    let last_saved_str = stats.last_saved_time
        .map(|t| format!("{} ago ({} saved)", format_duration(Utc::now().signed_duration_since(t)), stats.last_saved_count))
        .unwrap_or_else(|| "Never".into());
    
    let ids_per_sec = if let Some(t) = stats.last_saved_time {
        let elapsed = Utc::now().signed_duration_since(t).num_seconds();
        if elapsed > 0 {
            format!(" | {:.1} IDs/sec", stats.last_saved_count as f64 / elapsed as f64)
        } else {
            String::new()
        }
    } else {
        String::new()
    };
    
    // Create spans for each line of text
    let line1 = Spans::from(vec![
        Span::styled(" Total Collected: ", Style::default().fg(Color::White)),
        Span::styled(stats.total_collected.to_string(), Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Span::styled(
            {
                let elapsed_secs = Utc::now().signed_duration_since(stats.start_time).num_seconds();
                if elapsed_secs > 0 {
                    format!(" | {:.1} IDs/sec", stats.total_collected as f64 / elapsed_secs as f64)
                } else {
                    " | 0.0 IDs/sec".to_string()
                }
            }, 
            Style::default().fg(Color::Yellow)
        ),
    ]);
    
    let line2 = Spans::from(vec![
        Span::styled(" Total Saved: ", Style::default().fg(Color::White)),
        Span::styled(stats.total_saved.to_string(), Style::default().fg(Color::Green).add_modifier(Modifier::BOLD)),
    ]);
    
    let line3 = Spans::from(vec![
        Span::styled(" Last Saved: ", Style::default().fg(Color::White)),
        Span::styled(last_saved_str, Style::default().fg(Color::Cyan)),
        Span::styled(ids_per_sec, Style::default().fg(Color::LightMagenta)),
    ]);
    
    let line4 = Spans::from(vec![
        Span::styled(" Proxies: ", Style::default().fg(Color::White)),
        Span::styled(proxy_count.to_string(), 
                    Style::default().fg(if proxy_count < config.proxy_min_pool { Color::Red } else { Color::Green })),
        Span::styled(" │ Workers: ", Style::default().fg(Color::White)),
        Span::styled(config.max_workers.to_string(), Style::default().fg(Color::Green)),
    ]);
    
    let line5 = Spans::from(vec![
        Span::styled(" Press ", Style::default().fg(Color::Gray)),
        Span::styled("?", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
        Span::styled(" to see all keybinds", Style::default().fg(Color::Gray)),
    ]);
    
    // Combine all lines into Text
    let global_text = Text::from(vec![line1, line2, line3, line4, line5]);
    
    let stats_paragraph = Paragraph::new(global_text)
        .block(global_block);
    
    f.render_widget(stats_paragraph, area);
}

fn draw_worker_list<B: Backend>(
    f: &mut Frame<B>,
    area: Rect,
    worker_stats_vec: &[WorkerStat],
    anim_chars: [char; 8],
    anim_index: usize,
    mut scroll_offset: usize,
) {
    let worker_block = Block::default()
        .title(" Worker Status ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::LightGreen))
        .border_type(ratatui::widgets::BorderType::Rounded);
    
    // Render the block separately
    f.render_widget(worker_block.clone(), area);
    
    // Use the inner area for the list content
    let inner_area = worker_block.inner(area);
    
    // Calculate visible_items based on terminal height
    let visible_items = inner_area.height as usize;
    // Calculate max_scroll based on the number of items that can fit in the terminal
    let max_scroll = worker_stats_vec.len().saturating_sub(visible_items);
    // Limit scroll_offset to the valid range
    scroll_offset = scroll_offset.min(max_scroll);
    
    // Create a list of worker items
    let worker_items: Vec<ListItem> = worker_stats_vec
        .iter()
        .skip(scroll_offset)
        .take(visible_items)
        .map(|ws| {
            // Determine worker status color
            let status_color = match ws.status.as_str() {
                "Active" => Color::Green,
                "Initializing" => Color::Yellow,
                "Error" => Color::Red,
                "Waiting" => Color::Blue,
                _ => Color::White,
            };
            
            // Calculate time since last activity
            let inactive_secs = ws.last_activity.elapsed().as_secs();
            let activity_color = if inactive_secs > 30 {
                Color::Red
            } else if inactive_secs > 10 {
                Color::Yellow
            } else {
                Color::Green
            };
            
            // Format proxy display
            let proxy_display = match &ws.proxy {
                Some(p) => {
                    let proxy_str = p.chars().take(20).collect::<String>();
                    // Add padding if needed
                    format!("{:20}", proxy_str)
                },
                None => format!("{:20}", "Direct"),
            };
            
            // Format video ID display
            let id_display = ws.current_id.chars().take(11).collect::<String>();
            
            // Create styled spans for each component
            let mut spans = vec![
                Span::styled(
                    format!("{} ", anim_chars[(anim_index + ws.id) % anim_chars.len()]),
                    Style::default().fg(activity_color),
                ),
                Span::styled(
                    format!("W{:>2}: ", ws.id + 1),
                    Style::default().fg(Color::LightBlue),
                ),
                Span::styled(
                    format!("{:<11}", id_display),
                    Style::default().fg(Color::Yellow),
                ),
                Span::styled(" │ ", Style::default().fg(Color::Gray)),
                Span::styled(
                    format!("S: {:<16}", ws.status),
                    Style::default().fg(status_color),
                ),
                Span::styled(" │ ", Style::default().fg(Color::Gray)),
                Span::styled(
                    format!("P: {}", proxy_display),
                    Style::default().fg(if ws.proxy.is_some() { Color::Cyan } else { Color::Gray }),
                ),
                Span::styled(" │ ", Style::default().fg(Color::Gray)),
                Span::styled(
                    format!("T: {:>7}", ws.total_collected),
                    Style::default().fg(Color::Green),
                ),
                Span::styled(" │ ", Style::default().fg(Color::Gray)),
                Span::styled(
                    format!("N: {:>5}", ws.new_in_cycle),
                    Style::default().fg(Color::Magenta),
                ),
            ];
            
            // Add IDs per second
            spans.push(Span::styled(" │ ", Style::default().fg(Color::Gray)));
            spans.push(Span::styled(
                format!("Rate: {:.1}", ws.ids_per_second), 
                Style::default().fg(Color::Yellow)
            ));
            
            ListItem::new(Spans::from(spans))
        })
        .collect();
    
    // Create list widget
    let list = List::new(worker_items);
    f.render_widget(list, inner_area);
}

fn draw_logs_section<B: Backend>(
    f: &mut Frame<B>,
    area: Rect,
    logs: &[Log],
    max_logs_to_show: usize,
    filter: &LogFilter,
) {
    // Use rounded border style for a btop-like appearance
    let log_block = Block::default()
        .title(format!(" Logs [Filter: {}] ", filter.display_name()))
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Cyan))
        .border_type(ratatui::widgets::BorderType::Rounded);
    
    // Render the block first
    f.render_widget(log_block.clone(), area);
    
    // Use the inner area for content
    let inner_area = log_block.inner(area);
    
    // Ensure at least one log is shown
    let max_logs_to_show = max_logs_to_show.max(1);
    
    // Filter logs based on the current filter
    let filtered_logs: Vec<&Log> = logs.iter()
        .filter(|log| filter.matches(&log.log_type))
        .collect();
    
    // Get at most max_logs_to_show most recent logs, in reverse order (newest first)
    let visible_logs = if filtered_logs.is_empty() {
        vec![Spans::from(Span::styled(
            format!(" No logs matching filter: {}", filter.display_name()),
            Style::default().fg(Color::Gray),
        ))]
    } else {
        filtered_logs.iter()
            .rev()
            .take(max_logs_to_show)
            .map(|log| {
                // Determine log type color
                let log_type_color = match log.log_type {
                    LogType::Info => Color::White,
                    LogType::Warning => Color::Yellow,
                    LogType::Error => Color::Red,
                    LogType::Success => Color::Green,
                    LogType::Debug => Color::DarkGray,
                };
                
                // Format timestamp
                let timestamp = log.timestamp.format("%H:%M:%S");
                
                // Format worker ID if present - match style with worker list
                let worker_span = if let Some(worker_id) = log.worker_id {
            Span::styled(
                        format!("W{:>2} ", worker_id + 1), // Match format with worker list display
                        Style::default().fg(Color::LightBlue),
                    )
                } else {
                    Span::raw("SYS ")
                };
                
                // Format log type
                let log_type_span = Span::styled(
                    format!("[{:?}]", log.log_type),
                    Style::default().fg(log_type_color),
                );
                
                // Timestamp span
                let time_span = Span::styled(
                    format!("{} ", timestamp),
                    Style::default().fg(Color::Gray),
                );
                
                // Message span
                let message_span = Span::styled(
                    log.message.clone(),
                    Style::default().fg(log_type_color),
                );
                
                Spans::from(vec![
                    time_span,
                    worker_span,
                    log_type_span,
                    Span::raw(" "),
                    message_span,
                ])
            })
            .collect()
    };
    
    let log_paragraph = Paragraph::new(Text::from(visible_logs))
        .wrap(ratatui::widgets::Wrap { trim: true });
    
    f.render_widget(log_paragraph, inner_area);
}

fn format_duration(duration: chrono::Duration) -> String {
    if duration.num_seconds() < 60 {
        format!("{}s", duration.num_seconds())
    } else if duration.num_minutes() < 60 {
        format!("{}m", duration.num_minutes())
    } else if duration.num_hours() < 24 {
         format!("{}h", duration.num_hours())
    } else {
         format!("{}d", duration.num_days())
    }
}

async fn shutdown(state: Arc<SharedState>, workers: Vec<JoinHandle<()>>, proxy_maintainer: JoinHandle<()>, ui: JoinHandle<()>) {
    log(&state, LogType::Info, "Starting shutdown procedure...".to_string(), None).await;
    
    // Wait for up to 2 seconds for tasks to respond to shutdown signal
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Cancel UI first to free the terminal
    ui.abort();
    match tokio::time::timeout(Duration::from_secs(3), ui).await {
        Ok(_) => log(&state, LogType::Success, "UI task finished cleanly.".to_string(), None).await,
        Err(_) => log(&state, LogType::Warning, "UI task timed out, forcibly cancelled.".to_string(), None).await,
    }

    // Cancel proxy maintainer
    proxy_maintainer.abort();
    match tokio::time::timeout(Duration::from_secs(3), proxy_maintainer).await {
        Ok(_) => log(&state, LogType::Success, "Proxy maintainer task finished cleanly.".to_string(), None).await,
        Err(_) => log(&state, LogType::Warning, "Proxy maintainer task timed out, forcibly cancelled.".to_string(), None).await,
    }

    // Abort workers with timeout
    for handle in &workers {
        handle.abort();
    }
    
    // Wait for each worker with timeout
    for (i, handle) in workers.into_iter().enumerate() {
        match tokio::time::timeout(Duration::from_secs(3), handle).await {
            Ok(_) => log(&state, LogType::Success, format!("Worker {} finished cleanly.", i).to_string(), None).await,
            Err(_) => log(&state, LogType::Warning, format!("Worker {} timed out, forcibly cancelled.", i).to_string(), None).await,
        }
    }
    
    log(&state, LogType::Info, "All worker tasks finished.".to_string(), None).await;

    // Save final IDs
    let final_ids_to_save = {
        let mut collected = state.collected_ids.lock().await;
        std::mem::take(&mut *collected)
    };

    if !final_ids_to_save.is_empty() {
        log(&state, LogType::Info, format!("Saving final {} IDs...", final_ids_to_save.len()).to_string(), None).await;
        let final_saved_count = save_batch(&state.db, final_ids_to_save).await;
        let final_total_saved = {
            let mut stats = state.stats.lock().await;
            stats.total_saved += final_saved_count;
            stats.total_saved
        };

        log(&state, LogType::Success, format!("Saved final {} IDs to database.", final_saved_count).to_string(), None).await;
        log(&state, LogType::Info, format!("Total IDs now in database: {}", final_total_saved).to_string(), None).await;
    } else {
        let final_total_saved = state.stats.lock().await.total_saved;
        log(&state, LogType::Info, "No new IDs collected during shutdown.".to_string(), None).await;
        log(&state, LogType::Info, format!("Total IDs in database: {}", final_total_saved).to_string(), None).await;
    }
    log(&state, LogType::Success, "Shutdown complete.".to_string(), None).await;
}

// Helper function to update worker status
async fn update_worker_status(
    worker_id: usize, 
    state: &Arc<SharedState>,
    status: &str, 
    error: Option<String>, 
    current_id: Option<String>
) {
    let mut stats_vec = state.worker_stats.lock().await;
    if let Some(worker_stat) = stats_vec.get_mut(worker_id) {
        worker_stat.status = status.to_string();
        worker_stat.last_activity = Instant::now();
        if let Some(id) = current_id {
            worker_stat.current_id = id;
        }
    }
    
    // If there's an error, log it with the error type
    if let Some(err) = error {
        log(&state, LogType::Error, err, Some(worker_id)).await;
    } else if status == "Active" {
        // Log status changes as info
        log(&state, LogType::Info, format!("Worker {} status: {}", worker_id + 1, status), Some(worker_id)).await;
    } else if status == "Stopping" {
        log(&state, LogType::Info, format!("Worker {} is stopping", worker_id + 1), Some(worker_id)).await;
    }
}
