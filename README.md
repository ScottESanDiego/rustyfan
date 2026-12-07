# rustyfan

Rust fan controller for Linux `hwmon` that supports arbitrary sensor-to-fan associations.

## Features

- Multiple sensors and multiple fans in one process.
- Weighted aggregation when a fan is linked to more than one sensor.
- One sensor can drive multiple fans.
- Per-fan correlation files (`PWM -> RPM`).
- Validate-only mode to verify config and paths and simulate one control-decision pass without PWM writes.
- Status mode to print resolved paths and normalized association weights.
- Per-fan fail-safe PWM when all linked sensors are unavailable or RPM monitoring detects a fault.

## Configuration Model

The config schema is fully association-based (legacy single-field schema is not supported).

- `sensors[]`: temperature inputs and curve ranges.
- `fans[]`: PWM/RPM endpoints, correlation files, and fan limits.
- `associations[]`: links from `sensor_id` to `fan_id` with weights.

See [etc/config.toml.example](etc/config.toml.example).

## Control Policy

For each fan, every associated sensor contributes a target RPM computed from that sensor's temperature curve and the fan's RPM range. The fan's final target RPM is a weighted average of available contributions.

A sensor's last successful reading is reused for two failed control cycles after retries. This replaces the previous unbounded reuse. On the third failed cycle the controller excludes the sensor and renormalizes the other weights. A sensor that has never returned a valid reading is excluded immediately. A successful read clears the failure count.

If no associated readings remain, the controller applies `fail_safe_pwm`, which defaults to full duty (`255`).

RPM health monitoring defaults to `rpm_health = "monitor"`. On a fault, the controller uses a recovery duty that can exceed `fail_safe_pwm`. It samples after the duty has settled and resumes normal control when RPM meets the floor for three consecutive samples and sensor input is available. When `rpm_health = "off"`, the daemon controls duty from temperature readings without resolving the tachometer or using `min_expected_rpm`. Calibration always needs a readable RPM input.

## Service and calibration

Run the daemon and calibration as root. They coordinate through per-channel locks under `/run/rustyfan`. Calibration reports a busy channel before changing it. The daemon continues controlling the other channels and periodically logs the busy channel and its recorded holder's PID, role, and fan ID. A calibration that stays running retains control of its channel until it exits or releases the lock.

On `SIGINT`, `SIGTERM`, or `SIGHUP`, rustyfan restores the original PWM mode. It also restores the original duty if the mode was manual. OpenRC allows ten seconds for graceful exit before escalating to `SIGKILL`, which bypasses restoration.

The daemon and `--validate-only` require a stable sysfs device identity for each fan. This check has no configuration override. Use `--status` to find the unverified channel, then inspect its device link with `readlink -f /sys/class/hwmon/hwmonN/device`. Check that the expected driver is loaded and that the configured chip name identifies a single device before retrying.

A completed calibration replaces its correlation JSON and keeps the previous file as `<filename>.backup`. A stop observed before publication preserves the existing files.

## Common Commands

Validate config and hardware paths without taking control:

```bash
rustyfan --config /etc/rustyfan/config.toml --validate-only
```

Print resolved runtime status (paths and normalized fan weights):

```bash
rustyfan --config /etc/rustyfan/config.toml --status
```

Run control loop:

```bash
rustyfan --config /etc/rustyfan/config.toml
```

Calibrate one fan by id:

```bash
rustyfan --config /etc/rustyfan/config.toml --calibrate-fan cpu_fan
```

Override calibration sweep defaults from CLI:

```bash
rustyfan --config /etc/rustyfan/config.toml \
	--calibrate-fan cpu_fan \
	--min-pwm-cal 20 --max-pwm-cal 255 --pwm-step-cal 5 --calibration-delay-ms 1500
```
