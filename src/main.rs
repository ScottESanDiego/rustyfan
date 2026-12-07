mod hwmon;
mod persistence;

use clap::Parser;
use directories::ProjectDirs;
use hwmon::{ChannelLock, Device, HwmonRoot, parse_spec};
use nix::unistd::Uid;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::{self, BufReader, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CorrelationPoint {
    pwm: u8,
    rpm: u32,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    interval: Option<u64>,
    sensors: Vec<SensorConfig>,
    fans: Vec<FanConfig>,
    associations: Vec<AssociationConfig>,
    calibration: Option<CalibrationConfig>,
}

impl Default for ConfigFile {
    fn default() -> Self {
        Self {
            interval: Some(5),
            sensors: Vec::new(),
            fans: Vec::new(),
            associations: Vec::new(),
            calibration: Some(CalibrationConfig::default()),
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct SensorConfig {
    id: String,
    spec: String,
    min_temp: f64,
    max_temp: f64,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct FanConfig {
    id: String,
    pwm_spec: String,
    rpm_spec: String,
    correlation_file: PathBuf,
    min_rpm: u32,
    max_rpm: u32,
    fail_safe_pwm: Option<u8>,
    min_expected_rpm: Option<u32>,
    #[serde(default)]
    rpm_health: RpmHealth,
}

#[derive(Debug, Default, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum RpmHealth {
    #[default]
    Monitor,
    Off,
}

impl RpmHealth {
    fn label(self) -> &'static str {
        match self {
            Self::Monitor => "monitor",
            Self::Off => "off",
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct AssociationConfig {
    sensor_id: String,
    fan_id: String,
    weight: f64,
    min_contribution_rpm: Option<u32>,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct CalibrationConfig {
    min_pwm: u8,
    max_pwm: u8,
    pwm_step: u8,
    delay_ms: u64,
}

impl Default for CalibrationConfig {
    fn default() -> Self {
        Self {
            min_pwm: 0,
            max_pwm: 255,
            pwm_step: 10,
            delay_ms: 2000,
        }
    }
}

#[derive(Parser, Debug)]
#[command(
    author,
    version,
    about = "Controls multiple fans from sensor associations."
)]
struct CliArgs {
    #[arg(long, short = 'c', value_name = "FILE_PATH")]
    config: Option<PathBuf>,

    #[arg(long)]
    verbose: bool,

    #[arg(long, value_name = "LEVEL")]
    log_level: Option<String>,

    #[arg(long)]
    allow_config_fallback: bool,

    #[arg(long)]
    validate_only: bool,

    #[arg(long)]
    status: bool,

    #[arg(long = "calibrate-fan", value_name = "FAN_ID")]
    calibrate_fan: Option<String>,

    #[arg(long, short = 'i', value_name = "SECONDS")]
    interval: Option<u64>,

    #[arg(long, value_name = "PWM_VAL")]
    min_pwm_cal: Option<u8>,

    #[arg(long, value_name = "PWM_VAL")]
    max_pwm_cal: Option<u8>,

    #[arg(long, value_name = "PWM_STEP")]
    pwm_step_cal: Option<u8>,

    #[arg(long, value_name = "MS")]
    calibration_delay_ms: Option<u64>,
}

struct ErrorRateLimiter {
    last_error_time: std::time::Instant,
    error_count: u32,
    suppressed_count: u32,
}

impl ErrorRateLimiter {
    fn new() -> Self {
        Self {
            last_error_time: std::time::Instant::now(),
            error_count: 0,
            suppressed_count: 0,
        }
    }

    fn should_log(&mut self) -> bool {
        let now = std::time::Instant::now();
        let elapsed = now.duration_since(self.last_error_time);

        if elapsed > Duration::from_secs(60) {
            if self.suppressed_count > 0 {
                warn!(
                    suppressed_count = self.suppressed_count,
                    "Suppressed similar errors in the last minute"
                );
            }
            self.last_error_time = now;
            self.error_count = 0;
            self.suppressed_count = 0;
        }

        self.error_count = self.error_count.saturating_add(1);
        if self.error_count <= 5 {
            true
        } else {
            self.suppressed_count = self.suppressed_count.saturating_add(1);
            false
        }
    }
}

fn init_logging(verbose: bool, cli_log_level: Option<&str>) -> Result<(), String> {
    let level = match cli_log_level {
        Some(level) => level.to_ascii_lowercase(),
        None => {
            if verbose {
                "debug".to_string()
            } else {
                "info".to_string()
            }
        }
    };

    let filter = EnvFilter::try_new(level)
        .or_else(|_| EnvFilter::try_new("info"))
        .map_err(|e| format!("Failed to initialize log filter: {}", e))?;

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .try_init()
        .map_err(|e| format!("Failed to initialize logger: {}", e))?;

    Ok(())
}

fn find_default_config_path() -> Option<PathBuf> {
    if let Some(proj_dirs) = ProjectDirs::from("com", "rustyfan", "rustyfan") {
        let user_config_path = proj_dirs.config_dir().join("config.toml");
        if user_config_path.exists() {
            return Some(user_config_path);
        }
    }

    let current_dir_path = PathBuf::from("./rustyfan.toml");
    if current_dir_path.exists() {
        return Some(current_dir_path);
    }

    None
}

fn load_config_file(
    config_path: Option<PathBuf>,
    allow_fallback: bool,
) -> Result<ConfigFile, String> {
    let path = match config_path.or_else(find_default_config_path) {
        Some(path) => path,
        None => {
            if allow_fallback {
                warn!(
                    "No config file specified/found, using empty defaults due to --allow-config-fallback"
                );
                return Ok(ConfigFile::default());
            }
            return Err("No config file specified and no default config found".to_string());
        }
    };

    info!(config_path = %path.display(), "Loading configuration file");
    match fs::read_to_string(&path) {
        Ok(contents) => match toml::from_str(&contents) {
            Ok(parsed) => Ok(parsed),
            Err(e) => {
                if allow_fallback {
                    warn!(error = %e, config_path = %path.display(), "Failed to parse config; using defaults due to --allow-config-fallback");
                    Ok(ConfigFile::default())
                } else {
                    Err(format!(
                        "Failed to parse config file '{}': {}",
                        path.display(),
                        e
                    ))
                }
            }
        },
        Err(e) => {
            if allow_fallback {
                warn!(error = %e, config_path = %path.display(), "Failed to read config; using defaults due to --allow-config-fallback");
                Ok(ConfigFile::default())
            } else {
                Err(format!(
                    "Failed to read config file '{}': {}",
                    path.display(),
                    e
                ))
            }
        }
    }
}

fn validate_config(config: &ConfigFile, interval_override: Option<u64>) -> Result<(), String> {
    if config.sensors.is_empty() {
        return Err("Config must contain at least one sensor".to_string());
    }
    if config.fans.is_empty() {
        return Err("Config must contain at least one fan".to_string());
    }
    if config.associations.is_empty() {
        return Err("Config must contain at least one sensor->fan association".to_string());
    }

    let mut sensor_ids = HashSet::new();
    for sensor in &config.sensors {
        if sensor.id.trim().is_empty() {
            return Err("Sensor id cannot be empty".to_string());
        }
        if !sensor_ids.insert(sensor.id.as_str()) {
            return Err(format!("Duplicate sensor id '{}'", sensor.id));
        }
        parse_spec(&sensor.spec)
            .map_err(|error| format!("Sensor '{}' has invalid spec: {error}", sensor.id))?;
        if !sensor.min_temp.is_finite()
            || !sensor.max_temp.is_finite()
            || sensor.min_temp >= sensor.max_temp
        {
            return Err(format!(
                "Sensor '{}' has invalid temperature range: {} to {}",
                sensor.id, sensor.min_temp, sensor.max_temp
            ));
        }
    }

    let mut fan_ids = HashSet::new();
    for fan in &config.fans {
        if fan.id.trim().is_empty() {
            return Err("Fan id cannot be empty".to_string());
        }
        if !fan_ids.insert(fan.id.as_str()) {
            return Err(format!("Duplicate fan id '{}'", fan.id));
        }
        parse_spec(&fan.pwm_spec)
            .map_err(|error| format!("Fan '{}' has invalid pwm_spec: {error}", fan.id))?;
        parse_spec(&fan.rpm_spec)
            .map_err(|error| format!("Fan '{}' has invalid rpm_spec: {error}", fan.id))?;
        if fan.min_expected_rpm == Some(0) {
            return Err(format!(
                "Fan '{}' min_expected_rpm must be positive",
                fan.id
            ));
        }
        if fan.min_rpm >= fan.max_rpm {
            return Err(format!(
                "Fan '{}' has invalid RPM range: {} >= {}",
                fan.id, fan.min_rpm, fan.max_rpm
            ));
        }
    }

    let mut weight_sums: HashMap<&str, f64> = HashMap::new();
    let mut associations_per_fan: HashMap<&str, usize> = HashMap::new();

    for (assoc_idx, assoc) in config.associations.iter().enumerate() {
        if !sensor_ids.contains(assoc.sensor_id.as_str()) {
            return Err(format!(
                "Association[{}] references unknown sensor_id '{}'",
                assoc_idx, assoc.sensor_id
            ));
        }
        if !fan_ids.contains(assoc.fan_id.as_str()) {
            return Err(format!(
                "Association[{}] references unknown fan_id '{}'",
                assoc_idx, assoc.fan_id
            ));
        }
        if !(assoc.weight.is_finite() && assoc.weight > 0.0) {
            return Err(format!(
                "Association[{}] sensor '{}' -> fan '{}' has invalid weight {}",
                assoc_idx, assoc.sensor_id, assoc.fan_id, assoc.weight
            ));
        }

        *weight_sums.entry(&assoc.fan_id).or_insert(0.0) += assoc.weight;
        *associations_per_fan.entry(&assoc.fan_id).or_insert(0) += 1;
    }

    for fan in &config.fans {
        let assoc_count = associations_per_fan
            .get(fan.id.as_str())
            .copied()
            .unwrap_or(0);
        if assoc_count == 0 {
            return Err(format!("Fan '{}' has no sensor associations", fan.id));
        }

        let weight_sum = weight_sums.get(fan.id.as_str()).copied().unwrap_or(0.0);
        if !weight_sum.is_finite() || weight_sum <= 0.0 {
            return Err(format!(
                "Fan '{}' associations must have positive total weight",
                fan.id
            ));
        }
    }

    let interval = interval_override.or(config.interval).unwrap_or(5);
    if interval == 0 {
        return Err("Interval must be > 0 seconds".to_string());
    }

    Ok(())
}

fn load_correlation(path: &Path) -> Result<Vec<CorrelationPoint>, io::Error> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut data: Vec<CorrelationPoint> = serde_json::from_reader(reader).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("JSON parsing error: {}", e),
        )
    })?;
    data.sort_unstable();
    Ok(data)
}

fn validate_correlation_data(data: &[CorrelationPoint]) -> Result<(), String> {
    if data.is_empty() {
        return Err("Correlation data is empty".to_string());
    }

    let mut seen_pwms = HashSet::new();
    for point in data {
        if !seen_pwms.insert(point.pwm) {
            return Err(format!(
                "Duplicate PWM value {} found in correlation data",
                point.pwm
            ));
        }
    }

    for i in 1..data.len() {
        if data[i].pwm <= data[i - 1].pwm {
            return Err(format!(
                "Correlation data not sorted by PWM: {} follows {}",
                data[i].pwm,
                data[i - 1].pwm
            ));
        }
    }

    if !data.iter().any(|p| p.rpm > 0) {
        return Err("No correlation points with RPM > 0".to_string());
    }

    Ok(())
}

fn calculate_target_rpm(
    temp: f64,
    min_temp: f64,
    max_temp: f64,
    min_rpm: u32,
    max_rpm: u32,
) -> u32 {
    if temp <= min_temp {
        return min_rpm;
    }
    if temp >= max_temp {
        return max_rpm;
    }

    let temp_range = max_temp - min_temp;
    if temp_range <= 0.0 {
        return max_rpm;
    }

    let rpm_range = max_rpm as f64 - min_rpm as f64;
    let target_rpm = min_rpm as f64 + (temp - min_temp) * rpm_range / temp_range;
    target_rpm.round().clamp(min_rpm as f64, max_rpm as f64) as u32
}

fn find_pwm_for_rpm(target_rpm: u32, correlation_data: &[CorrelationPoint]) -> Option<u8> {
    let min_spinning_pwm = correlation_data.iter().find(|p| p.rpm > 0)?.pwm;

    if target_rpm == 0 {
        return Some(min_spinning_pwm);
    }

    if let Some(point) = correlation_data
        .iter()
        .find(|point| point.rpm >= target_rpm)
    {
        if point.rpm > 0 {
            return Some(point.pwm);
        }
        return Some(min_spinning_pwm);
    }

    correlation_data
        .iter()
        .filter(|p| p.rpm > 0)
        .max_by_key(|p| p.rpm)
        .map(|p| p.pwm)
}

fn normalize_contributions(contribs: &[(u32, f64)]) -> u32 {
    let mut weighted_sum = 0.0_f64;
    let mut total_weight = 0.0_f64;

    for (rpm, weight) in contribs {
        weighted_sum += *rpm as f64 * *weight;
        total_weight += *weight;
    }

    if total_weight <= 0.0 {
        0
    } else {
        (weighted_sum / total_weight).round() as u32
    }
}

fn merged_calibration_config(base: Option<CalibrationConfig>, cli: &CliArgs) -> CalibrationConfig {
    let base = base.unwrap_or_default();
    CalibrationConfig {
        min_pwm: cli.min_pwm_cal.unwrap_or(base.min_pwm),
        max_pwm: cli.max_pwm_cal.unwrap_or(base.max_pwm),
        pwm_step: cli.pwm_step_cal.unwrap_or(base.pwm_step),
        delay_ms: cli.calibration_delay_ms.unwrap_or(base.delay_ms),
    }
}

const HWMON_ROOT: &str = "/sys/class/hwmon";
const LOCK_ROOT: &str = "/run/rustyfan";
const RETRY_DELAY: Duration = Duration::from_millis(50);
const WAIT_GRANULARITY: Duration = Duration::from_millis(200);
const SENSOR_GRACE_CYCLES: u8 = 2;
const RPM_RECOVERY_SAMPLES: u8 = 3;

#[derive(Clone)]
struct Endpoint {
    chip: String,
    name: String,
    device: Device,
}

impl Endpoint {
    fn bind(root: &HwmonRoot, spec: &str, input_suffix: bool) -> io::Result<Self> {
        let (chip, attribute) = parse_spec(spec).map_err(io::Error::other)?;
        let name = if input_suffix && !attribute.ends_with("_input") {
            format!("{attribute}_input")
        } else {
            attribute.to_owned()
        };
        let endpoint = Self {
            chip: chip.to_owned(),
            name,
            device: root.bind(chip, None)?,
        };
        endpoint.require_present(&endpoint.name)?;
        Ok(endpoint)
    }

    fn require_present(&self, attribute: &str) -> io::Result<()> {
        if self.device.is_present(attribute)? {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "{} is not available",
                    self.device.path().join(attribute).display()
                ),
            ))
        }
    }

    fn present(&self, attribute: &str) -> io::Result<bool> {
        self.device.is_present(attribute)
    }

    fn rebind(&mut self, root: &HwmonRoot, additional_attr: Option<&str>) -> io::Result<()> {
        let device = root.bind(&self.chip, Some(self.device.identity()))?;
        let replacement = Self {
            device,
            ..self.clone()
        };
        replacement.require_present(&replacement.name)?;
        if let Some(attribute) = additional_attr {
            replacement.require_present(attribute)?;
        }
        *self = replacement;
        Ok(())
    }

    fn read<T: std::str::FromStr>(&self) -> io::Result<T>
    where
        T::Err: std::error::Error + Send + Sync + 'static,
    {
        self.device
            .read(&self.name)?
            .trim()
            .parse()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    fn write_pwm(&self, running: &AtomicBool, duty: u8) -> io::Result<()> {
        let value = duty.to_string();
        retry(running, || self.device.write(&self.name, &value))
    }

    fn display_path(&self) -> PathBuf {
        self.device.path().join(&self.name)
    }
}

fn check_running(running: &AtomicBool) -> io::Result<()> {
    if running.load(Ordering::Relaxed) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "shutdown requested",
        ))
    }
}

fn wait(running: &AtomicBool, duration: Duration) -> io::Result<()> {
    let started = Instant::now();
    loop {
        check_running(running)?;
        let remaining = duration.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Ok(());
        }
        thread::sleep(remaining.min(WAIT_GRANULARITY));
    }
}

fn retry<T>(running: &AtomicBool, mut operation: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    for attempt in 0.. {
        check_running(running)?;
        match operation() {
            Err(_) if attempt < 3 => wait(running, RETRY_DELAY)?,
            result => return result,
        }
    }
    unreachable!("the last attempt returns its result")
}

struct AutoModeGuard {
    pwm: Endpoint,
    mode_name: String,
    original_mode: String,
    original_duty: Option<u8>,
    _lock: ChannelLock,
    #[cfg(test)]
    before_mode_restore: Option<Box<dyn FnOnce() + Send>>,
}

impl AutoModeGuard {
    fn acquire(
        pwm: &Endpoint,
        mode_name: &str,
        lock_dir: &Path,
        role: &str,
        fan_id: &str,
        running: &AtomicBool,
    ) -> io::Result<Self> {
        check_running(running)?;
        let lock = ChannelLock::acquire(lock_dir, &pwm.device, &pwm.name, role, fan_id)?;
        let original_mode = retry(running, || {
            pwm.device.read(mode_name).and_then(|raw| {
                let mode = raw.trim();
                mode.parse::<u32>()
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                Ok(mode.to_owned())
            })
        })?;
        let original_duty = if original_mode == "1" {
            Some(retry(running, || pwm.read::<u8>())?)
        } else {
            None
        };

        check_running(running)?;
        let guard = Self {
            pwm: pwm.clone(),
            mode_name: mode_name.to_owned(),
            original_mode,
            original_duty,
            _lock: lock,
            #[cfg(test)]
            before_mode_restore: None,
        };
        retry(running, || pwm.device.write(mode_name, "1"))?;
        Ok(guard)
    }
}

impl Drop for AutoModeGuard {
    fn drop(&mut self) {
        // The lock field is released only after this restoration completes.
        if let Some(duty) = self.original_duty
            && let Err(error) = self.pwm.device.write(&self.pwm.name, &duty.to_string())
        {
            error!(%error, path = %self.pwm.display_path().display(), "Failed to restore original PWM duty");
        }
        #[cfg(test)]
        if let Some(checkpoint) = self.before_mode_restore.take() {
            checkpoint();
        }
        if let Err(error) = self.pwm.device.write(&self.mode_name, &self.original_mode) {
            error!(%error, path = %self.pwm.device.path().join(&self.mode_name).display(), "Failed to restore original PWM mode");
        }
    }
}

fn temperature(endpoint: &Endpoint) -> io::Result<f64> {
    let degrees = f64::from(endpoint.read::<i32>()?) / 1000.0;
    if (-100.0..=200.0).contains(&degrees) {
        Ok(degrees)
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Suspicious temperature reading: {degrees:.1}C"),
        ))
    }
}

#[derive(Default)]
struct SensorHistory {
    previous: Option<f64>,
    failed_cycles: u8,
}

impl SensorHistory {
    fn sample(&mut self, reading: Option<f64>) -> Option<f64> {
        if let Some(reading) = reading {
            self.previous = Some(reading);
            self.failed_cycles = 0;
        } else {
            self.failed_cycles = self.failed_cycles.saturating_add(1);
        }

        if self.failed_cycles <= SENSOR_GRACE_CYCLES {
            self.previous
        } else {
            None
        }
    }
}

struct SensorRuntime {
    config: SensorConfig,
    temp: Endpoint,
    limiter: ErrorRateLimiter,
    history: SensorHistory,
}

#[derive(Clone, Copy)]
struct CommandedPwm {
    duty: u8,
    probe: bool,
}

#[derive(Default)]
struct FanHealth {
    previous: Option<CommandedPwm>,
    read_failures: u8,
    low_samples: u8,
    recovery_samples: u8,
    fault: bool,
}

impl FanHealth {
    fn sample(&mut self, rpm: Option<u32>, floor: u32, sensors_available: bool) {
        let Some(previous) = self.previous.take() else {
            return;
        };
        if self.fault {
            if previous.probe && rpm.is_some_and(|rpm| rpm >= floor) {
                self.recovery_samples = self.recovery_samples.saturating_add(1);
                if sensors_available && self.recovery_samples >= RPM_RECOVERY_SAMPLES {
                    *self = Self::default();
                }
            } else {
                self.recovery_samples = 0;
            }
            return;
        }

        match rpm {
            Some(rpm) if previous.duty > 50 && rpm < floor.div_ceil(2) => {
                self.low_samples = self.low_samples.saturating_add(1);
                self.read_failures = 0;
            }
            Some(_) => {
                self.low_samples = 0;
                self.read_failures = 0;
            }
            None => {
                self.low_samples = 0;
                self.read_failures = self.read_failures.saturating_add(1);
            }
        }
        self.fault = self.low_samples >= 5 || self.read_failures >= 3;
    }

    fn write_failed(&mut self) {
        if self.fault {
            self.recovery_samples = 0;
        } else {
            self.read_failures = 0;
            self.low_samples = 0;
        }
    }
}

struct FanRuntime {
    config: FanConfig,
    pwm: Endpoint,
    mode_name: String,
    tachometer: Option<Endpoint>,
    correlation: Vec<CorrelationPoint>,
    rpm_floor: u32,
    probe_duty: u8,
    pwm_limiter: ErrorRateLimiter,
    fail_safe_limiter: ErrorRateLimiter,
    binding_limiter: ErrorRateLimiter,
    tachometer_limiter: ErrorRateLimiter,
    health: FanHealth,
    fail_safe_active: bool,
    control: Option<AutoModeGuard>,
}

impl FanRuntime {
    fn pwm_present(&self) -> io::Result<bool> {
        Ok(self.pwm.present(&self.pwm.name)? && self.pwm.present(&self.mode_name)?)
    }

    fn ensure_control(&mut self, state: &ControlContext<'_>) -> io::Result<()> {
        if !retry(state.running, || self.pwm_present())? {
            self.control = None;
            self.health = FanHealth::default();
            self.pwm.rebind(state.root, Some(&self.mode_name))?;
        }
        if self.control.is_none() {
            self.control = Some(AutoModeGuard::acquire(
                &self.pwm,
                &self.mode_name,
                state.lock_dir,
                "daemon",
                &self.config.id,
                state.running,
            )?);
        }
        Ok(())
    }
}

struct RuntimeState {
    sensors: HashMap<String, SensorRuntime>,
    fans: HashMap<String, FanRuntime>,
    unavailable_sensors: HashMap<String, String>,
    unavailable_fans: HashMap<String, String>,
    associations_by_fan: HashMap<String, Vec<AssociationConfig>>,
    interval: Duration,
}

struct ControlContext<'a> {
    root: &'a HwmonRoot,
    lock_dir: &'a Path,
    running: &'a AtomicBool,
}

fn rpm_endpoint(root: &HwmonRoot, fan: &FanConfig) -> Result<Endpoint, String> {
    Endpoint::bind(root, &fan.rpm_spec, true).map_err(|error| {
        format!(
            "Fan '{}' rpm_spec '{}' (rpm_health={}) is unavailable: {error}",
            fan.id,
            fan.rpm_spec,
            fan.rpm_health.label()
        )
    })
}

fn build_fan(root: &HwmonRoot, fan: &FanConfig) -> Result<FanRuntime, String> {
    let pwm = Endpoint::bind(root, &fan.pwm_spec, false)
        .map_err(|error| format!("Fan '{}': {error}", fan.id))?;
    let mode_name = format!("{}_enable", pwm.name);
    pwm.require_present(&mode_name)
        .map_err(|error| format!("Fan '{}': {error}", fan.id))?;
    let tachometer = if fan.rpm_health == RpmHealth::Monitor {
        Some(rpm_endpoint(root, fan)?)
    } else {
        None
    };
    persistence::validate_correlation_parent(&fan.correlation_file)
        .map_err(|error| format!("Fan '{}' correlation destination: {error}", fan.id))?;
    let correlation = load_correlation(&fan.correlation_file)
        .map_err(|error| format!("Failed loading correlation for fan '{}': {error}", fan.id))?;
    validate_correlation_data(&correlation)
        .map_err(|error| format!("Invalid correlation for fan '{}': {error}", fan.id))?;
    let rpm_floor = fan.min_expected_rpm.unwrap_or_else(|| {
        correlation
            .iter()
            .map(|point| point.rpm)
            .filter(|&rpm| rpm > 0)
            .min()
            .expect("validated correlation includes positive RPM")
    });
    let probe_duty = correlation
        .iter()
        .filter(|point| point.rpm >= rpm_floor)
        .map(|point| point.pwm)
        .min()
        .unwrap_or(255)
        .max(fan.fail_safe_pwm.unwrap_or(255));

    Ok(FanRuntime {
        config: fan.clone(),
        pwm,
        mode_name,
        tachometer,
        correlation,
        rpm_floor,
        probe_duty,
        pwm_limiter: ErrorRateLimiter::new(),
        fail_safe_limiter: ErrorRateLimiter::new(),
        binding_limiter: ErrorRateLimiter::new(),
        tachometer_limiter: ErrorRateLimiter::new(),
        health: FanHealth::default(),
        fail_safe_active: false,
        control: None,
    })
}

fn build_runtime(
    config: &ConfigFile,
    interval_override: Option<u64>,
    root: &HwmonRoot,
    status: bool,
) -> Result<RuntimeState, String> {
    let mut sensors = HashMap::new();
    let mut unavailable_sensors = HashMap::new();
    let mut unavailable_fans = HashMap::new();
    for sensor in &config.sensors {
        match Endpoint::bind(root, &sensor.spec, true) {
            Ok(temp) => {
                sensors.insert(
                    sensor.id.clone(),
                    SensorRuntime {
                        config: sensor.clone(),
                        temp,
                        limiter: ErrorRateLimiter::new(),
                        history: SensorHistory::default(),
                    },
                );
            }
            Err(error) if status => {
                unavailable_sensors.insert(sensor.id.clone(), error.to_string());
            }
            Err(error) => return Err(format!("Sensor '{}': {error}", sensor.id)),
        }
    }

    let mut fans = HashMap::new();
    for fan in &config.fans {
        match build_fan(root, fan) {
            Ok(runtime) => {
                fans.insert(fan.id.clone(), runtime);
            }
            Err(error) if status => {
                unavailable_fans.insert(fan.id.clone(), error);
            }
            Err(error) => return Err(error),
        }
    }
    let mut associations_by_fan = HashMap::<String, Vec<AssociationConfig>>::new();
    for assoc in &config.associations {
        associations_by_fan
            .entry(assoc.fan_id.clone())
            .or_default()
            .push(assoc.clone());
    }

    Ok(RuntimeState {
        sensors,
        fans,
        unavailable_sensors,
        unavailable_fans,
        associations_by_fan,
        interval: Duration::from_secs(interval_override.or(config.interval).unwrap_or(5)),
    })
}

enum Decision {
    Normal { duty: u8, rpm: u32 },
    SensorFailSafe(u8),
}

fn decide(
    fan: &FanRuntime,
    associations: &[AssociationConfig],
    sensors: &HashMap<String, SensorRuntime>,
    sampled: &HashMap<String, f64>,
) -> Result<Decision, String> {
    let contributions: Vec<_> = associations
        .iter()
        .filter_map(|association| {
            let sensor = &sensors[&association.sensor_id].config;
            let temperature = sampled.get(&association.sensor_id)?;
            let target = calculate_target_rpm(
                *temperature,
                sensor.min_temp,
                sensor.max_temp,
                fan.config.min_rpm,
                fan.config.max_rpm,
            )
            .max(association.min_contribution_rpm.unwrap_or(0));
            Some((target, association.weight))
        })
        .collect();

    if contributions.is_empty() {
        return Ok(Decision::SensorFailSafe(
            fan.config.fail_safe_pwm.unwrap_or(255),
        ));
    }

    let rpm = normalize_contributions(&contributions).clamp(fan.config.min_rpm, fan.config.max_rpm);
    let duty = find_pwm_for_rpm(rpm, &fan.correlation)
        .ok_or_else(|| format!("Could not find PWM for fan '{}'", fan.config.id))?;
    Ok(Decision::Normal { duty, rpm })
}

fn read_rpm(endpoint: &mut Endpoint, state: &ControlContext<'_>) -> io::Result<u32> {
    retry(state.running, || {
        if !endpoint.present(&endpoint.name)? {
            endpoint.rebind(state.root, None)?;
        }
        endpoint.read()
    })
}

fn sample_temperatures(
    sensors: &mut HashMap<String, SensorRuntime>,
    state: &ControlContext<'_>,
) -> HashMap<String, f64> {
    let mut sampled = HashMap::new();
    for (id, sensor) in sensors {
        if check_running(state.running).is_err() {
            break;
        }
        let reading = retry(state.running, || {
            if !sensor.temp.present(&sensor.temp.name)? {
                sensor.temp.rebind(state.root, None)?;
            }
            temperature(&sensor.temp)
        });
        match reading {
            Ok(value) => {
                sampled.insert(
                    id.clone(),
                    sensor.history.sample(Some(value)).expect("fresh reading"),
                );
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => break,
            Err(error) => {
                if sensor.limiter.should_log() {
                    warn!(sensor_id = id, %error, "Failed to read sensor temperature");
                }
                if let Some(value) = sensor.history.sample(None) {
                    sampled.insert(id.clone(), value);
                }
            }
        }
    }
    sampled
}

fn run_control_cycle(
    runtime: &mut RuntimeState,
    state: &ControlContext<'_>,
    verbose: bool,
) -> Result<(), String> {
    let sampled = sample_temperatures(&mut runtime.sensors, state);
    for (fan_id, fan) in &mut runtime.fans {
        if check_running(state.running).is_err() {
            break;
        }
        if let Err(error) = fan.ensure_control(state) {
            if error.kind() != io::ErrorKind::Interrupted && fan.binding_limiter.should_log() {
                warn!(fan_id, %error, "PWM channel unavailable");
            }
            continue;
        }

        let decision = decide(
            fan,
            &runtime.associations_by_fan[fan_id],
            &runtime.sensors,
            &sampled,
        )?;
        let sensors_available = matches!(decision, Decision::Normal { .. });
        if let Some(tachometer) = fan.tachometer.as_mut()
            && fan.health.previous.is_some()
        {
            let rpm = match read_rpm(tachometer, state) {
                Ok(rpm) => Some(rpm),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => break,
                Err(error) => {
                    if fan.tachometer_limiter.should_log() {
                        warn!(fan_id, %error, "Failed to read fan RPM");
                    }
                    None
                }
            };
            let had_fault = fan.health.fault;
            fan.health.sample(rpm, fan.rpm_floor, sensors_available);
            if fan.health.fault != had_fault {
                if fan.health.fault {
                    warn!(fan_id, ?rpm, "RPM fault detected");
                } else {
                    info!(fan_id, "RPM fault cleared");
                }
            }
        }

        let (duty, fail_safe, probe) = if fan.health.fault {
            (fan.probe_duty, true, true)
        } else {
            match decision {
                Decision::Normal { duty, rpm } => {
                    if verbose {
                        debug!(
                            fan_id,
                            target_rpm = rpm,
                            target_pwm = duty,
                            "Applied weighted sensor aggregation"
                        );
                    }
                    (duty, false, false)
                }
                Decision::SensorFailSafe(duty) => (duty, true, false),
            }
        };
        if fail_safe != fan.fail_safe_active {
            fan.fail_safe_active = fail_safe;
            if fail_safe {
                warn!(fan_id, duty, "Fan entered fail-safe");
            } else {
                info!(fan_id, "Fan left fail-safe");
            }
        }

        match fan.pwm.write_pwm(state.running, duty) {
            Ok(()) => {
                if fan.tachometer.is_some() {
                    fan.health.previous = Some(CommandedPwm { duty, probe });
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => break,
            Err(error) => {
                fan.health.write_failed();
                let limiter = if fail_safe {
                    &mut fan.fail_safe_limiter
                } else {
                    &mut fan.pwm_limiter
                };
                if limiter.should_log() {
                    warn!(fan_id, duty, fail_safe, %error, "Failed to write fan PWM");
                }
            }
        }
    }
    Ok(())
}

fn run_control_loop(
    runtime: &mut RuntimeState,
    state: &ControlContext<'_>,
    verbose: bool,
) -> Result<(), String> {
    info!(
        interval_seconds = runtime.interval.as_secs(),
        "Starting multi-fan control loop"
    );
    while check_running(state.running).is_ok() {
        run_control_cycle(runtime, state, verbose)?;
        if wait(state.running, runtime.interval).is_err() {
            break;
        }
    }
    info!("Control loop terminated");
    Ok(())
}

fn run_validate_only(runtime: &RuntimeState, running: &AtomicBool) -> Result<(), String> {
    let mut sampled = HashMap::new();
    for (id, sensor) in &runtime.sensors {
        let value = retry(running, || temperature(&sensor.temp))
            .map_err(|error| format!("Sensor '{id}' temperature check failed: {error}"))?;
        sampled.insert(id.clone(), value);
    }
    for (id, fan) in &runtime.fans {
        if let Some(tachometer) = &fan.tachometer {
            retry(running, || tachometer.read::<u32>())
                .map_err(|error| format!("Fan '{id}' RPM check failed: {error}"))?;
        }
        match decide(
            fan,
            &runtime.associations_by_fan[id],
            &runtime.sensors,
            &sampled,
        )? {
            Decision::Normal { duty, rpm } => {
                info!(
                    fan_id = id,
                    target_rpm = rpm,
                    target_pwm = duty,
                    "Would set fan PWM"
                );
            }
            Decision::SensorFailSafe(duty) => {
                info!(fan_id = id, target_pwm = duty, "Would set fail-safe PWM");
            }
        }
    }
    info!("Configuration and hardware paths validated");
    Ok(())
}

fn write_status(
    config: &ConfigFile,
    runtime: &RuntimeState,
    mut output: impl Write,
) -> io::Result<()> {
    writeln!(output, "rustyfan status")?;
    writeln!(output, "  interval_seconds: {}", runtime.interval.as_secs())?;
    writeln!(output, "  sensors: {}", config.sensors.len())?;
    writeln!(output, "  fans: {}", config.fans.len())?;
    writeln!(output, "\nSensors:")?;
    for sensor in &config.sensors {
        let sensor_id = &sensor.id;
        if let Some(runtime_sensor) = runtime.sensors.get(sensor_id) {
            writeln!(
                output,
                "  - {sensor_id}: spec={} path={} temp_range=[{:.1}, {:.1}]",
                sensor.spec,
                runtime_sensor.temp.display_path().display(),
                sensor.min_temp,
                sensor.max_temp,
            )?;
        } else {
            writeln!(
                output,
                "  - {sensor_id}: unverified ({})",
                runtime.unavailable_sensors[sensor_id]
            )?;
        }
    }
    writeln!(output, "\nFans:")?;
    for fan_config in &config.fans {
        let fan_id = &fan_config.id;
        let health = fan_config.rpm_health.label();
        if let Some(fan) = runtime.fans.get(fan_id) {
            writeln!(
                output,
                "  - {fan_id}: pwm={} pwm_enable={} corr={} rpm_health={health} rpm_range=[{}, {}] fail_safe_pwm={}",
                fan.pwm.display_path().display(),
                fan.pwm.device.path().join(&fan.mode_name).display(),
                fan_config.correlation_file.display(),
                fan_config.min_rpm,
                fan_config.max_rpm,
                fan_config.fail_safe_pwm.unwrap_or(255),
            )?;
            if let Some(tachometer) = &fan.tachometer {
                writeln!(output, "    rpm={}", tachometer.display_path().display())?;
            }
        } else {
            writeln!(
                output,
                "  - {fan_id}: rpm_health={health} unverified ({})",
                runtime.unavailable_fans[fan_id],
            )?;
        }
        if fan_config.rpm_health == RpmHealth::Off && fan_config.min_expected_rpm.is_some() {
            writeln!(
                output,
                "    warning: min_expected_rpm is ignored with rpm_health=off"
            )?;
        }
        let associations = &runtime.associations_by_fan[fan_id];
        let total: f64 = associations.iter().map(|assoc| assoc.weight).sum();
        writeln!(output, "    associations (normalized weights):")?;
        for assoc in associations {
            writeln!(
                output,
                "      - sensor={} raw_weight={:.4} normalized={:.4} min_contribution_rpm={:?}",
                assoc.sensor_id,
                assoc.weight,
                assoc.weight / total,
                assoc.min_contribution_rpm,
            )?;
        }
    }
    Ok(())
}

fn run_calibration(
    fan: &FanConfig,
    calibration: &CalibrationConfig,
    state: &ControlContext<'_>,
) -> Result<(), Box<dyn std::error::Error>> {
    persistence::validate_correlation_parent(&fan.correlation_file)?;
    let pwm = Endpoint::bind(state.root, &fan.pwm_spec, false)?;
    let mode_name = format!("{}_enable", pwm.name);
    let tachometer = rpm_endpoint(state.root, fan)?;
    if let Err(error) = retry(state.running, || tachometer.read::<u32>()) {
        if error.kind() == io::ErrorKind::Interrupted {
            return Err(error.into());
        }
        return Err(format!(
            "Fan '{}' rpm_spec '{}' (rpm_health={}) is unreadable for calibration: {error}",
            fan.id,
            fan.rpm_spec,
            fan.rpm_health.label()
        )
        .into());
    }
    check_running(state.running)?;
    hwmon::prepare_lock_directory(state.lock_dir)?;
    let _guard = AutoModeGuard::acquire(
        &pwm,
        &mode_name,
        state.lock_dir,
        "calibration",
        &fan.id,
        state.running,
    )?;
    println!("--- Starting calibration for fan '{}' ---", fan.id);
    println!("PWM Path: {}", pwm.display_path().display());
    println!("RPM Path: {}", tachometer.display_path().display());
    println!("Correlation file: {}", fan.correlation_file.display());

    let mut duties: Vec<_> = (calibration.min_pwm..=calibration.max_pwm)
        .step_by(usize::from(calibration.pwm_step.max(1)))
        .collect();
    duties.extend([calibration.min_pwm, calibration.max_pwm]);
    duties.sort_unstable();
    duties.dedup();

    let mut points = Vec::new();
    for duty in duties {
        pwm.write_pwm(state.running, duty)?;
        wait(state.running, Duration::from_millis(calibration.delay_ms))?;
        match retry(state.running, || tachometer.read::<u32>()) {
            Ok(rpm) => {
                println!("PWM {duty} -> {rpm} RPM");
                points.push(CorrelationPoint { pwm: duty, rpm });
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => return Err(error.into()),
            Err(error) => warn!(duty, %error, "Unable to sample calibration RPM"),
        }
    }
    check_running(state.running)?;
    validate_correlation_data(&points)?;
    persistence::save_correlation(
        &points,
        &fan.correlation_file,
        state.lock_dir,
        state.running,
    )?;
    Ok(())
}

fn install_signal_handler() -> Result<Arc<AtomicBool>, ctrlc::Error> {
    let running = Arc::new(AtomicBool::new(true));
    let stop = Arc::clone(&running);
    ctrlc::set_handler(move || {
        stop.store(false, Ordering::Relaxed);
        info!("Shutdown requested");
    })?;
    Ok(running)
}

fn run(cli: &CliArgs, state: &ControlContext<'_>) -> Result<(), Box<dyn std::error::Error>> {
    let config = load_config_file(cli.config.clone(), cli.allow_config_fallback)?;
    validate_config(&config, cli.interval)?;

    if !cli.status
        && !cli.validate_only
        && let Some(calibrate) = cli.calibrate_fan.as_deref()
    {
        let fan = config
            .fans
            .iter()
            .find(|fan| fan.id == calibrate)
            .ok_or_else(|| format!("Unknown fan id for calibration: '{calibrate}'"))?;
        let calibration = merged_calibration_config(config.calibration, cli);
        match run_calibration(fan, &calibration, state) {
            Err(error)
                if !state.running.load(Ordering::Relaxed)
                    && error
                        .downcast_ref::<io::Error>()
                        .is_some_and(|error| error.kind() == io::ErrorKind::Interrupted) =>
            {
                return Ok(());
            }
            result => return result,
        }
    }

    let mut runtime = build_runtime(&config, cli.interval, state.root, cli.status)?;
    if cli.status {
        write_status(&config, &runtime, io::stdout().lock())?;
    } else if cli.validate_only {
        run_validate_only(&runtime, state.running)?;
    } else {
        hwmon::prepare_lock_directory(state.lock_dir)?;
        run_control_loop(&mut runtime, state, cli.verbose)?;
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = CliArgs::parse();
    if !Uid::effective().is_root() {
        return Err("Root privileges are required".into());
    }
    init_logging(cli.verbose, cli.log_level.as_deref())?;
    let running = install_signal_handler()?;
    let root = HwmonRoot::new(Path::new(HWMON_ROOT));
    run(
        &cli,
        &ControlContext {
            root: &root,
            lock_dir: Path::new(LOCK_ROOT),
            running: &running,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn weighted_aggregation_renormalizes() {
        let contribs = vec![(1000_u32, 0.7_f64), (2000_u32, 0.3_f64)];
        assert_eq!(normalize_contributions(&contribs), 1300);

        let contribs_missing = vec![(2000_u32, 0.3_f64)];
        assert_eq!(normalize_contributions(&contribs_missing), 2000);
    }

    #[test]
    fn validates_association_references() {
        let cfg = ConfigFile {
            interval: Some(5),
            sensors: vec![SensorConfig {
                id: "cpu".to_string(),
                spec: "k10temp/temp1".to_string(),
                min_temp: 40.0,
                max_temp: 80.0,
            }],
            fans: vec![FanConfig {
                id: "cpu_fan".to_string(),
                pwm_spec: "nct6799/pwm1".to_string(),
                rpm_spec: "nct6799/fan1".to_string(),
                correlation_file: PathBuf::from("fan.json"),
                min_rpm: 500,
                max_rpm: 2000,
                fail_safe_pwm: Some(200),
                min_expected_rpm: Some(400),
                rpm_health: RpmHealth::Monitor,
            }],
            associations: vec![AssociationConfig {
                sensor_id: "missing".to_string(),
                fan_id: "cpu_fan".to_string(),
                weight: 1.0,
                min_contribution_rpm: None,
            }],
            calibration: Some(CalibrationConfig::default()),
        };

        let err = validate_config(&cfg, None).expect_err("validation should fail");
        assert!(err.contains("unknown sensor_id"));
    }

    #[test]
    fn sample_grace_ends_on_third_failed_cycle() {
        let mut history = SensorHistory::default();
        assert_eq!(history.sample(None), None);
        assert_eq!(history.sample(Some(42.0)), Some(42.0));
        assert_eq!(history.sample(None), Some(42.0));
        assert_eq!(history.sample(None), Some(42.0));
        assert_eq!(history.sample(None), None);
        assert_eq!(history.sample(Some(46.0)), Some(46.0));
        assert_eq!(history.sample(None), Some(46.0));
    }

    #[test]
    fn health_trips_with_floor_one_and_recovery_needs_three_good_probes() {
        let mut health = FanHealth::default();
        let duty = CommandedPwm {
            duty: 80,
            probe: false,
        };
        for _ in 0..4 {
            health.previous = Some(duty);
            health.sample(Some(0), 1, true);
            assert!(!health.fault);
        }
        health.previous = Some(duty);
        health.sample(Some(0), 1, true);
        assert!(health.fault);

        let probe = CommandedPwm {
            duty: 200,
            probe: true,
        };
        health.previous = Some(probe);
        health.sample(Some(1), 1, true);
        health.write_failed();
        for expected in [true, true, false] {
            health.previous = Some(probe);
            health.sample(Some(1), 1, true);
            assert_eq!(health.fault, expected);
        }
    }

    #[test]
    fn tachometer_errors_and_low_readings_have_distinct_streaks() {
        let mut health = FanHealth::default();
        for reading in [None, None, Some(0), None, None] {
            health.previous = Some(CommandedPwm {
                duty: 80,
                probe: false,
            });
            health.sample(reading, 200, true);
            assert!(!health.fault);
        }
        health.previous = Some(CommandedPwm {
            duty: 80,
            probe: false,
        });
        health.sample(None, 200, true);
        assert!(health.fault);
    }

    #[test]
    fn sample_configuration_and_positive_floor_validation() {
        let mut config: ConfigFile =
            toml::from_str(include_str!("../etc/config.toml.example")).unwrap();
        assert!(
            config
                .fans
                .iter()
                .all(|fan| fan.rpm_health == RpmHealth::Monitor)
        );
        config.fans[0].min_expected_rpm = Some(1);
        assert!(validate_config(&config, None).is_ok());
        config.fans[0].min_expected_rpm = Some(0);
        assert!(
            validate_config(&config, None)
                .unwrap_err()
                .contains("must be positive")
        );
        config.fans[0].rpm_health = RpmHealth::Off;
        config.fans[0].min_expected_rpm = None;
        config.fans[0].rpm_spec = "device/../escape".to_owned();
        assert!(
            validate_config(&config, None)
                .unwrap_err()
                .contains("invalid rpm_spec")
        );
        let example = include_str!("../etc/config.toml.example");
        assert!(toml::from_str::<ConfigFile>(&format!("unknown_field = true\n{example}")).is_err());
    }

    struct Fixture {
        root: PathBuf,
        device: PathBuf,
    }

    impl Fixture {
        fn new(calibration: bool) -> Self {
            use std::os::unix::fs::symlink;
            use std::sync::atomic::AtomicU32;
            static NEXT: AtomicU32 = AtomicU32::new(0);
            let root = loop {
                let id = NEXT.fetch_add(1, Ordering::Relaxed);
                let path = std::env::temp_dir()
                    .join(format!("rustyfan-runtime-{}-{id}", std::process::id()));
                match fs::create_dir(&path) {
                    Ok(()) => break path,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(error) => panic!("fixture creation failed: {error}"),
                }
            };
            let device = root.join("devices/chip/hwmon/hwmon0");
            fs::create_dir_all(&device).unwrap();
            fs::create_dir_all(root.join("class/hwmon")).unwrap();
            symlink(
                "../../devices/chip/hwmon/hwmon0",
                root.join("class/hwmon/hwmon0"),
            )
            .unwrap();
            symlink("../..", device.join("device")).unwrap();
            fs::write(device.join("name"), "fixture-chip").unwrap();
            fs::write(device.join("pwm1"), "17").unwrap();
            fs::write(device.join("pwm1_enable"), "1").unwrap();
            fs::write(device.join("temp1_input"), "70000").unwrap();
            if calibration {
                fs::write(device.join("fan1_input"), "500").unwrap();
            }
            fs::write(
                root.join("correlation.json"),
                r#"[{"pwm": 180, "rpm": 500}]"#,
            )
            .unwrap();
            let rpm_spec = if calibration {
                "fixture-chip/fan1"
            } else {
                "missing-tach/fan1"
            };
            fs::write(
                root.join("config.toml"),
                format!(
                    r#"interval = 1
[[sensors]]
id = "test-temp"
spec = "fixture-chip/temp1"
min_temp = 30.0
max_temp = 70.0
[[fans]]
id = "test-fan"
pwm_spec = "fixture-chip/pwm1"
rpm_spec = "{rpm_spec}"
rpm_health = "off"
correlation_file = "{}"
min_rpm = 100
max_rpm = 500
[[associations]]
sensor_id = "test-temp"
fan_id = "test-fan"
weight = 1.0
"#,
                    root.join("correlation.json").display()
                ),
            )
            .unwrap();
            Self { root, device }
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[test]
    fn validation_off_accepts_missing_tachometer_without_writing_hardware() {
        let fixture = Fixture::new(false);
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let state = ControlContext {
            root: &root,
            lock_dir: &fixture.root.join("locks"),
            running: &running,
        };
        let args = CliArgs::parse_from([
            "rustyfan",
            "--config",
            fixture.root.join("config.toml").to_str().unwrap(),
            "--validate-only",
        ]);
        run(&args, &state).unwrap();
        assert!(!state.lock_dir.exists());
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "17"
        );

        let args = CliArgs::parse_from([
            "rustyfan",
            "--config",
            fixture.root.join("config.toml").to_str().unwrap(),
            "--calibrate-fan",
            "test-fan",
        ]);
        let error = run(&args, &state).unwrap_err().to_string();
        assert!(
            error.contains("test-fan") && error.contains("rpm_spec") && error.contains("off"),
            "{error}"
        );
        assert!(!state.lock_dir.exists());
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "17"
        );
    }

    #[test]
    fn calibration_can_publish_first_correlation_file() {
        let fixture = Fixture::new(true);
        let correlation = fixture.root.join("correlation.json");
        fs::remove_file(&correlation).unwrap();
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let lock_dir = fixture.root.join("locks");
        let args = CliArgs::parse_from([
            "rustyfan",
            "--config",
            fixture.root.join("config.toml").to_str().unwrap(),
            "--calibrate-fan",
            "test-fan",
            "--min-pwm-cal",
            "180",
            "--max-pwm-cal",
            "180",
            "--calibration-delay-ms",
            "0",
        ]);

        run(
            &args,
            &ControlContext {
                root: &root,
                lock_dir: &lock_dir,
                running: &running,
            },
        )
        .unwrap();
        assert_eq!(
            load_correlation(&correlation).unwrap(),
            vec![CorrelationPoint { pwm: 180, rpm: 500 }]
        );
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "17"
        );
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1_enable")).unwrap(),
            "1"
        );
    }

    #[test]
    fn mode_guard_keeps_automatic_mode_and_excludes_other_operators() {
        let fixture = Fixture::new(true);
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let lock_dir = fixture.root.join("locks");
        let pwm = Endpoint::bind(&root, "fixture-chip/pwm1", false).unwrap();
        let enable = fixture.device.join("pwm1_enable");
        fs::write(&enable, "2").unwrap();

        for (owner, contender) in [("daemon", "calibration"), ("calibration", "daemon")] {
            let guard =
                AutoModeGuard::acquire(&pwm, "pwm1_enable", &lock_dir, owner, "a", &running)
                    .unwrap();
            assert_eq!(fs::read_to_string(&enable).unwrap(), "1");
            pwm.device.write(&pwm.name, "100").unwrap();

            let failure =
                AutoModeGuard::acquire(&pwm, "pwm1_enable", &lock_dir, contender, "b", &running)
                    .err()
                    .unwrap();
            assert_eq!(failure.kind(), io::ErrorKind::WouldBlock);
            assert!(failure.to_string().contains(&format!("role={owner}")));
            drop(guard);
            assert_eq!(fs::read_to_string(&enable).unwrap(), "2");
            assert_eq!(
                fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
                "100"
            );
        }
    }

    #[test]
    fn calibration_stays_locked_out_between_duty_and_mode_restoration() {
        let fixture = Fixture::new(true);
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let lock_dir = fixture.root.join("locks");
        let config = load_config_file(Some(fixture.root.join("config.toml")), false).unwrap();
        let pwm = Endpoint::bind(&root, &config.fans[0].pwm_spec, false).unwrap();
        let running = AtomicBool::new(true);
        let mut guard = AutoModeGuard::acquire(
            &pwm,
            "pwm1_enable",
            &lock_dir,
            "daemon",
            "test-fan",
            &running,
        )
        .unwrap();
        pwm.device.write("pwm1", "180").unwrap();
        pwm.device.write("pwm1_enable", "2").unwrap();

        let mut contender = config.fans[0].clone();
        contender.correlation_file = fixture.root.join("different.json");
        let context = ControlContext {
            root: &root,
            lock_dir: &lock_dir,
            running: &running,
        };
        let sweep = CalibrationConfig {
            min_pwm: 120,
            max_pwm: 120,
            delay_ms: 0,
            ..CalibrationConfig::default()
        };
        let contender_during = contender.clone();
        let sweep_during = sweep.clone();
        let pwm_during = pwm.clone();
        let root_during = fixture.root.join("class/hwmon");
        let lock_dir_during = lock_dir.clone();
        guard.before_mode_restore = Some(Box::new(move || {
            assert_eq!(pwm_during.read::<u8>().unwrap(), 17);
            assert_eq!(pwm_during.device.read("pwm1_enable").unwrap(), "2");
            let error = run_calibration(
                &contender_during,
                &sweep_during,
                &ControlContext {
                    root: &HwmonRoot::new(&root_during),
                    lock_dir: &lock_dir_during,
                    running: &AtomicBool::new(true),
                },
            )
            .unwrap_err();
            assert_eq!(
                error.downcast_ref::<io::Error>().unwrap().kind(),
                io::ErrorKind::WouldBlock
            );
            assert_eq!(pwm_during.read::<u8>().unwrap(), 17);
            assert!(!contender_during.correlation_file.exists());
        }));

        drop(guard);
        assert_eq!(pwm.device.read("pwm1_enable").unwrap(), "1");
        run_calibration(&contender, &sweep, &context).unwrap();
        assert_eq!(pwm.read::<u8>().unwrap(), 17);
        assert_eq!(pwm.device.read("pwm1_enable").unwrap(), "1");
        assert!(contender.correlation_file.exists());
    }

    #[test]
    fn failed_channel_setup_does_not_prevent_restoring_the_acquired_channel() {
        let fixture = Fixture::new(false);
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let context = ControlContext {
            root: &root,
            lock_dir: &fixture.root.join("locks"),
            running: &running,
        };
        let mut config = load_config_file(Some(fixture.root.join("config.toml")), false).unwrap();
        let mut invalid = config.fans[0].clone();
        invalid.id = "broken-fan".to_owned();
        invalid.pwm_spec = "fixture-chip/pwm2".to_owned();
        config.fans.push(invalid);
        let mut association = config.associations[0].clone();
        association.fan_id = "broken-fan".to_owned();
        config.associations.push(association);
        fs::write(fixture.device.join("pwm2"), "50").unwrap();
        fs::write(fixture.device.join("pwm2_enable"), "invalid").unwrap();

        let mut runtime = build_runtime(&config, None, &root, false).unwrap();
        run_control_cycle(&mut runtime, &context, false).unwrap();
        assert!(runtime.fans["test-fan"].control.is_some());
        assert!(runtime.fans["broken-fan"].control.is_none());
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "180"
        );
        drop(runtime);
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "17"
        );
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm2")).unwrap(),
            "50"
        );
    }

    #[test]
    fn default_sensor_fail_safe_controls_pwm_after_grace_and_recovers() {
        let fixture = Fixture::new(false);
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let locks = fixture.root.join("locks");
        let context = ControlContext {
            root: &root,
            lock_dir: &locks,
            running: &running,
        };
        let config = load_config_file(Some(fixture.root.join("config.toml")), false).unwrap();
        let mut runtime = build_runtime(&config, None, &root, false).unwrap();
        let temperature = fixture.device.join("temp1_input");
        let pwm = fixture.device.join("pwm1");

        run_control_cycle(&mut runtime, &context, false).unwrap();
        assert_eq!(fs::read_to_string(&pwm).unwrap(), "180");
        fs::remove_file(&temperature).unwrap();
        for duty in ["180", "180", "255"] {
            run_control_cycle(&mut runtime, &context, false).unwrap();
            assert_eq!(fs::read_to_string(&pwm).unwrap(), duty);
        }
        fs::write(&temperature, "70000").unwrap();
        run_control_cycle(&mut runtime, &context, false).unwrap();
        assert_eq!(fs::read_to_string(&pwm).unwrap(), "180");
    }

    #[test]
    fn rpm_fault_probes_at_calibrated_floor_until_three_settled_samples() {
        let fixture = Fixture::new(true);
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let locks = fixture.root.join("locks");
        let context = ControlContext {
            root: &root,
            lock_dir: &locks,
            running: &running,
        };
        let mut config = load_config_file(Some(fixture.root.join("config.toml")), false).unwrap();
        let config_fan = &mut config.fans[0];
        config_fan.rpm_health = RpmHealth::Monitor;
        config_fan.min_expected_rpm = Some(500);
        config_fan.fail_safe_pwm = Some(70);
        fs::write(
            &config_fan.correlation_file,
            r#"[{"pwm": 90, "rpm": 140}, {"pwm": 180, "rpm": 500}]"#,
        )
        .unwrap();
        fs::write(fixture.device.join("temp1_input"), "30000").unwrap();
        let tachometer = fixture.device.join("fan1_input");
        fs::write(&tachometer, "0").unwrap();
        let mut runtime = build_runtime(&config, None, &root, false).unwrap();
        let pwm = fixture.device.join("pwm1");

        for _ in 0..5 {
            run_control_cycle(&mut runtime, &context, false).unwrap();
            assert_eq!(fs::read_to_string(&pwm).unwrap(), "90");
        }
        run_control_cycle(&mut runtime, &context, false).unwrap();
        assert_eq!(fs::read_to_string(&pwm).unwrap(), "180");
        assert_eq!(runtime.fans["test-fan"].health.recovery_samples, 0);

        fs::write(&tachometer, "500").unwrap();
        for expected in ["180", "180", "90"] {
            run_control_cycle(&mut runtime, &context, false).unwrap();
            assert_eq!(fs::read_to_string(&pwm).unwrap(), expected);
        }
        assert!(!runtime.fans["test-fan"].health.fault);

        // With no calibrated point that reaches the requested floor, probe at full duty.
        config.fans[0].min_expected_rpm = Some(501);
        let unachievable = build_runtime(&config, None, &root, false).unwrap();
        assert_eq!(unachievable.fans["test-fan"].probe_duty, 255);
    }

    #[test]
    fn control_rebinds_original_chip_and_leaves_same_name_replacement_untouched() {
        use std::os::unix::fs::symlink;
        let fixture = Fixture::new(false);
        let class = fixture.root.join("class/hwmon");
        let root = HwmonRoot::new(&class);
        let running = AtomicBool::new(true);
        let locks = fixture.root.join("locks");
        let context = ControlContext {
            root: &root,
            lock_dir: &locks,
            running: &running,
        };
        let config = load_config_file(Some(fixture.root.join("config.toml")), false).unwrap();
        let mut runtime = build_runtime(&config, None, &root, false).unwrap();
        run_control_cycle(&mut runtime, &context, false).unwrap();
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "180"
        );

        // A different instance takes the original class slot, while the initial device
        // reappears in a new slot and retains its stable parent identity.
        let original = fixture.root.join("devices/chip/hwmon/hwmon1");
        let replacement = fixture.root.join("devices/replacement/hwmon/hwmon0");
        for (path, duty) in [(&original, "29"), (&replacement, "77")] {
            fs::create_dir_all(path).unwrap();
            symlink("../..", path.join("device")).unwrap();
            fs::write(path.join("name"), "fixture-chip").unwrap();
            fs::write(path.join("temp1_input"), "70000").unwrap();
            fs::write(path.join("pwm1"), duty).unwrap();
            fs::write(path.join("pwm1_enable"), "2").unwrap();
        }
        fs::remove_file(class.join("hwmon0")).unwrap();
        symlink(
            "../../devices/replacement/hwmon/hwmon0",
            class.join("hwmon0"),
        )
        .unwrap();
        symlink("../../devices/chip/hwmon/hwmon1", class.join("hwmon1")).unwrap();

        run_control_cycle(&mut runtime, &context, false).unwrap();
        assert_eq!(fs::read_to_string(original.join("pwm1")).unwrap(), "180");
        assert_eq!(
            fs::read_to_string(original.join("pwm1_enable")).unwrap(),
            "1"
        );
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "17"
        );
        assert_eq!(fs::read_to_string(replacement.join("pwm1")).unwrap(), "77");
        assert_eq!(
            fs::read_to_string(replacement.join("pwm1_enable")).unwrap(),
            "2"
        );
        drop(runtime);
        assert_eq!(
            fs::read_to_string(original.join("pwm1_enable")).unwrap(),
            "2"
        );
        assert_eq!(fs::read_to_string(replacement.join("pwm1")).unwrap(), "77");
        assert_eq!(
            fs::read_to_string(replacement.join("pwm1_enable")).unwrap(),
            "2"
        );
    }

    #[test]
    fn missing_tachometer_uses_fail_safe_and_recovers_when_it_returns() {
        let fixture = Fixture::new(true);
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let locks = fixture.root.join("locks");
        let context = ControlContext {
            root: &root,
            lock_dir: &locks,
            running: &running,
        };
        let mut config = load_config_file(Some(fixture.root.join("config.toml")), false).unwrap();
        config.fans[0].rpm_health = RpmHealth::Monitor;
        let mut runtime = build_runtime(&config, None, &root, false).unwrap();
        let tachometer = fixture.device.join("fan1_input");
        let pwm = fixture.device.join("pwm1");
        run_control_cycle(&mut runtime, &context, false).unwrap();

        fs::remove_file(&tachometer).unwrap();
        for expected in ["180", "180", "255", "255"] {
            run_control_cycle(&mut runtime, &context, false).unwrap();
            assert_eq!(fs::read_to_string(&pwm).unwrap(), expected);
        }
        assert!(runtime.fans["test-fan"].health.fault);

        fs::write(&tachometer, "500").unwrap();
        for expected in ["255", "255", "180"] {
            run_control_cycle(&mut runtime, &context, false).unwrap();
            assert_eq!(fs::read_to_string(&pwm).unwrap(), expected);
        }
        assert!(!runtime.fans["test-fan"].health.fault);
    }

    #[test]
    fn validation_rejects_missing_correlation_parent_and_invalid_off_rpm_spec() {
        let fixture = Fixture::new(false);
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let locks = fixture.root.join("locks");
        let context = ControlContext {
            root: &root,
            lock_dir: &locks,
            running: &running,
        };
        let config_path = fixture.root.join("config.toml");
        let config = fs::read_to_string(&config_path).unwrap();
        let args = CliArgs::parse_from([
            "rustyfan",
            "--config",
            config_path.to_str().unwrap(),
            "--validate-only",
        ]);
        let cases = [
            (
                config.replace("correlation.json", "missing/correlation.json"),
                "correlation destination",
            ),
            (
                config.replace("missing-tach/fan1", "missing-tach/../fan1"),
                "invalid rpm_spec",
            ),
        ];
        for (contents, diagnostic) in cases {
            fs::write(&config_path, contents).unwrap();
            let error = run(&args, &context).unwrap_err().to_string();
            assert!(error.contains(diagnostic), "{error}");
        }
        assert!(!locks.exists());
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "17"
        );
    }

    #[test]
    fn stop_prevents_a_pending_sensor_fail_safe_write() {
        let fixture = Fixture::new(false);
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let locks = fixture.root.join("locks");
        let context = ControlContext {
            root: &root,
            lock_dir: &locks,
            running: &running,
        };
        let config = load_config_file(Some(fixture.root.join("config.toml")), false).unwrap();
        let mut runtime = build_runtime(&config, None, &root, false).unwrap();
        let fan = runtime.fans.get_mut("test-fan").unwrap();
        fan.ensure_control(&context).unwrap();
        let Decision::SensorFailSafe(duty) = decide(
            fan,
            &runtime.associations_by_fan["test-fan"],
            &runtime.sensors,
            &HashMap::new(),
        )
        .unwrap() else {
            panic!("a missing sensor should request fail-safe duty");
        };
        assert_eq!(duty, 255);

        running.store(false, Ordering::Relaxed);
        let error = fan.pwm.write_pwm(&running, duty).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "17"
        );
    }

    #[test]
    fn read_only_status_reports_unverified_hardware_while_startup_rejects_it() {
        use std::os::unix::fs::symlink;
        let fixture = Fixture::new(false);
        let device = fixture.device.join("device");
        fs::remove_file(&device).unwrap();
        symlink("../../missing", device).unwrap();
        let root = HwmonRoot::new(&fixture.root.join("class/hwmon"));
        let running = AtomicBool::new(true);
        let locks = fixture.root.join("locks");
        let context = ControlContext {
            root: &root,
            lock_dir: &locks,
            running: &running,
        };
        let config_path = fixture.root.join("config.toml");
        let config = fs::read_to_string(&config_path).unwrap().replace(
            "rpm_health = \"off\"",
            "rpm_health = \"off\"\nmin_expected_rpm = 500",
        );
        fs::write(&config_path, config).unwrap();
        let config = load_config_file(Some(config_path.clone()), false).unwrap();
        let status = build_runtime(&config, None, &root, true).unwrap();
        let mut output = Vec::new();
        write_status(&config, &status, &mut output).unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains("test-fan: rpm_health=off unverified ("));
        assert!(output.contains("min_expected_rpm is ignored"));
        for mode in [Some("--status"), Some("--validate-only"), None] {
            let mut args = vec!["rustyfan", "--config", config_path.to_str().unwrap()];
            args.extend(mode);
            assert_eq!(
                run(&CliArgs::parse_from(args), &context).is_ok(),
                mode == Some("--status")
            );
        }
        assert!(!locks.exists());
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1")).unwrap(),
            "17"
        );
    }

    const SIGNAL_FIXTURE_ENV: &str = "RUSTYFAN_TEST_SIGNAL_FIXTURE";
    const SIGNAL_CALIBRATION_ENV: &str = "RUSTYFAN_TEST_SIGNAL_CALIBRATION";

    #[test]
    #[ignore = "invoked by the signal integration tests"]
    fn signal_fixture_child() {
        let Some(path) = std::env::var_os(SIGNAL_FIXTURE_ENV) else {
            return;
        };
        let path = PathBuf::from(path);
        let root = HwmonRoot::new(&path.join("class/hwmon"));
        let running = install_signal_handler().unwrap();
        let mut args = vec![
            std::ffi::OsString::from("rustyfan"),
            "--config".into(),
            path.join("config.toml").into_os_string(),
        ];
        if std::env::var_os(SIGNAL_CALIBRATION_ENV).is_some() {
            args.extend(
                [
                    "--calibrate-fan",
                    "test-fan",
                    "--calibration-delay-ms",
                    "5000",
                ]
                .map(std::ffi::OsString::from),
            );
        }
        run(
            &CliArgs::parse_from(args),
            &ControlContext {
                root: &root,
                lock_dir: &path.join("locks"),
                running: &running,
            },
        )
        .unwrap();
    }

    fn check_shutdown(calibration: bool, signal: nix::sys::signal::Signal) {
        use std::process::{Command, Stdio};
        let fixture = Fixture::new(calibration);
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "tests::signal_fixture_child", "--ignored"])
            .env(SIGNAL_FIXTURE_ENV, &fixture.root)
            .stdout(Stdio::null());
        if calibration {
            command.env(SIGNAL_CALIBRATION_ENV, "1");
        }
        let mut child = command.spawn().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let pwm = fixture.device.join("pwm1");
        loop {
            if fs::read_to_string(&pwm).is_ok_and(|duty| {
                duty.trim().parse::<u8>() == Ok(if calibration { 0 } else { 180 })
            }) {
                break;
            }
            if let Some(status) = child.try_wait().unwrap() {
                panic!("test runtime exited before writing PWM: {status}");
            }
            if Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("test runtime never wrote PWM");
            }
            thread::sleep(Duration::from_millis(10));
        }
        nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(child.id().try_into().unwrap()),
            signal,
        )
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "test runtime failed on shutdown: {status}"
                );
                break;
            }
            if Instant::now() >= deadline {
                child.kill().unwrap();
                child.wait().unwrap();
                panic!("test runtime did not stop");
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(fs::read_to_string(pwm).unwrap().trim(), "17");
        assert_eq!(
            fs::read_to_string(fixture.device.join("pwm1_enable"))
                .unwrap()
                .trim(),
            "1"
        );
        assert_eq!(
            fs::read_to_string(fixture.root.join("correlation.json")).unwrap(),
            r#"[{"pwm": 180, "rpm": 500}]"#
        );
        assert!(!fixture.root.join("correlation.json.backup").exists());
    }

    #[test]
    fn sigterm_restores_the_daemon_pwm_duty_and_mode() {
        check_shutdown(false, nix::sys::signal::Signal::SIGTERM);
    }

    #[test]
    fn sighup_cancels_calibration_restoring_pwm_and_preserving_correlation() {
        check_shutdown(true, nix::sys::signal::Signal::SIGHUP);
    }
}
