//! One sampler per daemon, independent of the number of clusters and open pages.
use pctl_control::model::now_ms;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const INTERVAL: Duration = Duration::from_secs(3);
const HOUR_MS: u64 = 3_600_000;

fn cpu(stat: &str) -> Option<[u64; 2]> {
    // Guest time is already included in user and nice. Treat I/O wait as idle.
    let mut fields = stat
        .lines()
        .next()?
        .strip_prefix("cpu ")?
        .split_whitespace();
    let mut ticks = [0u64; 2];
    for i in 0..8 {
        let group = usize::from(matches!(i, 3 | 4));
        ticks[group] = ticks[group].checked_add(fields.next()?.parse().ok()?)?;
    }
    Some(ticks)
}

fn memory(info: &str) -> Option<f64> {
    let kb = |key| {
        info.lines()
            .find_map(|line| line.strip_prefix(key))?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()
    };
    let total = kb("MemTotal:")?;
    let used = total.checked_sub(kb("MemAvailable:")?)?;
    (total > 0).then(|| 100.0 * used as f64 / total as f64)
}

type Devices = BTreeMap<PathBuf, [u64; 2]>;

fn devices(root: &str, read: fn(&Path) -> Option<[u64; 2]>) -> Devices {
    fs::read_dir(root)
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            read(&path).map(|pair| (path, pair))
        })
        .collect()
}

fn disk(path: &Path) -> Option<[u64; 2]> {
    // /sys/block excludes partitions. Ignore software layers (dm, md, loop).
    if !path.join("device").exists() {
        return None;
    }
    sectors(&fs::read_to_string(path.join("stat")).ok()?)
}

fn sectors(stat: &str) -> Option<[u64; 2]> {
    let field = |n| stat.split_whitespace().nth(n)?.parse().ok();
    Some([field(2)?, field(6)?])
}

fn interface(path: &Path) -> Option<[u64; 2]> {
    // Count traffic at the lower interfaces of bridges, bonds and VLANs only.
    if path.ends_with("lo")
        || fs::read_dir(path)
            .ok()?
            .flatten()
            .any(|file| file.file_name().as_encoded_bytes().starts_with(b"lower_"))
    {
        return None;
    }
    let bytes = |file| {
        fs::read_to_string(path.join("statistics").join(file))
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    Some([bytes("rx_bytes")?, bytes("tx_bytes")?])
}

fn delta(previous: [u64; 2], current: [u64; 2]) -> Option<[f64; 2]> {
    Some([
        current[0].checked_sub(previous[0])? as f64,
        current[1].checked_sub(previous[1])? as f64,
    ])
}

fn rates(previous: &Devices, current: &Devices, scale: f64) -> Option<[f64; 2]> {
    // Difference each device before summing so hotplug and counter resets cannot spike rates.
    current
        .iter()
        .filter_map(|(path, &counters)| delta(*previous.get(path)?, counters))
        .reduce(|[a, b], [c, d]| [a + c, b + d])
        .map(|pair| pair.map(|v| v * scale))
}

#[derive(Default)]
struct Counters {
    cpu: Option<[u64; 2]>,
    memory: Option<f64>,
    disks: Devices,
    interfaces: Devices,
}

impl Counters {
    fn read() -> Self {
        Self {
            cpu: fs::read_to_string("/proc/stat").ok().and_then(|s| cpu(&s)),
            memory: fs::read_to_string("/proc/meminfo")
                .ok()
                .and_then(|s| memory(&s)),
            disks: devices("/sys/block", disk),
            interfaces: devices("/sys/class/net", interface),
        }
    }

    fn usage(&self, previous: &Self, elapsed: Duration) -> Usage {
        if elapsed.is_zero() || elapsed > 3 * INTERVAL {
            return Usage {
                memory: self.memory,
                ..Usage::default()
            };
        }
        let cpu = previous.cpu.zip(self.cpu).and_then(|(old, new)| {
            let [busy, idle] = delta(old, new)?;
            (busy + idle > 0.0).then(|| 100.0 * busy / (busy + idle))
        });
        let scale = 1.0 / elapsed.as_secs_f64();
        Usage {
            cpu,
            memory: self.memory,
            // Linux block statistics use 512-byte sectors regardless of device block size.
            disk: rates(&previous.disks, &self.disks, 512.0 * scale),
            network: rates(&previous.interfaces, &self.interfaces, scale),
        }
    }
}

#[derive(Default)]
struct Usage {
    cpu: Option<f64>,
    memory: Option<f64>,
    disk: Option<[f64; 2]>,
    network: Option<[f64; 2]>,
}

// Each chart has a fixed number of time buckets. Missing samples never count as zero.
#[derive(Clone, Default)]
struct Bucket {
    slot: u64,
    sums: [f64; 4],
    counts: [u32; 4],
}

struct Window {
    step_ms: u64,
    buckets: Vec<Bucket>,
}

impl Window {
    fn new(step_secs: u64, count: usize) -> Self {
        Self {
            step_ms: step_secs * 1000,
            buckets: vec![Bucket::default(); count],
        }
    }

    fn span_ms(&self) -> u64 {
        self.step_ms * self.buckets.len() as u64
    }

    fn record(&mut self, time_ms: u64, usage: &Usage) {
        let slot = time_ms / self.step_ms;
        let index = slot as usize % self.buckets.len();
        let bucket = &mut self.buckets[index];
        if bucket.slot != slot {
            *bucket = Bucket {
                slot,
                ..Bucket::default()
            };
        }
        let total = |[a, b]: [f64; 2]| a + b;
        let values = [
            usage.cpu,
            usage.memory,
            usage.disk.map(total),
            usage.network.map(total),
        ];
        for (i, value) in values.into_iter().enumerate() {
            if let Some(value) = value {
                bucket.sums[i] += value;
                bucket.counts[i] += 1;
            }
        }
    }

    fn series(&self, since_ms: u64, time_ms: u64) -> Value {
        let end = time_ms / self.step_ms;
        let n = self.buckets.len() as u64;
        let start = (since_ms / self.step_ms).max(end.saturating_sub(n - 1));
        let points = |i: usize| {
            (start..=end)
                .map(|slot| {
                    let bucket = &self.buckets[(slot % n) as usize];
                    (bucket.slot == slot && bucket.counts[i] > 0)
                        .then(|| bucket.sums[i] / f64::from(bucket.counts[i]))
                })
                .collect::<Vec<_>>()
        };
        json!({
            "span_ms":self.span_ms(), "from_ms":since_ms.max(start * self.step_ms),
            "cpu":points(0), "memory":points(1), "io":points(2), "network":points(3)
        })
    }
}

pub struct Metrics {
    since_ms: Option<u64>,
    time_ms: u64,
    current: Usage,
    windows: [Window; 4],
}

impl Metrics {
    fn new() -> Self {
        Self {
            since_ms: None,
            time_ms: 0,
            current: Usage::default(),
            windows: [
                Window::new(INTERVAL.as_secs(), 120),
                Window::new(60, 60),
                Window::new(15 * 60, 96),
                Window::new(60 * 60, 168),
            ],
        }
    }

    pub fn start() -> std::io::Result<Arc<Mutex<Self>>> {
        let metrics = Arc::new(Mutex::new(Self::new()));
        let shared = metrics.clone();
        std::thread::Builder::new()
            .name("host-metrics".into())
            .spawn(move || {
                let mut previous = Counters::default();
                let mut last = Instant::now();
                loop {
                    let now = Instant::now();
                    let time_ms = now_ms();
                    let counters = Counters::read();
                    let usage = counters.usage(&previous, now - last);
                    shared.lock().unwrap().record(time_ms, usage);
                    last = now;
                    previous = counters;
                    std::thread::sleep(INTERVAL.saturating_sub(now.elapsed()));
                }
            })?;
        Ok(metrics)
    }

    fn record(&mut self, time_ms: u64, usage: Usage) {
        if time_ms < self.time_ms {
            *self = Self::new();
        }
        self.since_ms.get_or_insert(time_ms);
        for window in &mut self.windows {
            window.record(time_ms, &usage);
        }
        self.time_ms = time_ms;
        self.current = usage;
    }

    pub fn snapshot(&self, now: u64, history: bool) -> Value {
        let Some(since_ms) = self.since_ms else {
            return Value::Null;
        };
        if now.abs_diff(self.time_ms) > 3 * INTERVAL.as_millis() as u64 {
            return Value::Null;
        }
        let values = &self.current;
        let mut data = json!({
            "time_ms":self.time_ms, "cpu":values.cpu, "memory":values.memory,
            "read":values.disk.map(|d| d[0]), "write":values.disk.map(|d| d[1]),
            "rx":values.network.map(|n| n[0]), "tx":values.network.map(|n| n[1]),
        });
        if history {
            // Use the finest resolution that covers the available history. A
            // new daemon can serve all three time ranges with one short series.
            let age = self.time_ms - since_ms;
            let mut series = Vec::new();
            for window in &self.windows {
                if window.span_ms() < age.min(HOUR_MS) {
                    continue;
                }
                series.push(window.series(since_ms, self.time_ms));
                if window.span_ms() >= age {
                    break;
                }
            }
            data["history"] = Value::Array(series);
        }
        data
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_uses_available_memory_and_elapsed_time() {
        let before = Counters {
            cpu: cpu("cpu  10 5 8 100 10 2 4 1 5 2\ncpu0 0 0 0"),
            disks: Devices::from([("sda".into(), sectors("20 2 1024 7 1 2 0 4 0 0 0").unwrap())]),
            interfaces: Devices::from([("eth0".into(), [50, 12])]),
            ..Counters::default()
        };
        let after = Counters {
            cpu: cpu("cpu  15 5 10 120 20 2 5 3 9 2"),
            memory: memory("MemTotal: 8000 kB\nMemFree: 500 kB\nMemAvailable: 2000 kB"),
            disks: Devices::from([("sda".into(), sectors("30 2 3072 9 4 5 8 8 0 0 0").unwrap())]),
            interfaces: Devices::from([("eth0".into(), [70, 92])]),
        };
        let usage = after.usage(&before, Duration::from_secs(2));
        assert_eq!(usage.cpu, Some(25.0));
        assert_eq!(usage.memory, Some(75.0));
        assert_eq!(usage.disk, Some([524288.0, 2048.0]));
        assert_eq!(usage.network, Some([10.0, 40.0]));
        let first = after.usage(&Counters::default(), INTERVAL);
        assert_eq!(first.memory, usage.memory);
        assert_eq!((first.cpu, first.disk, first.network), (None, None, None));
        assert_eq!(after.usage(&before, Duration::ZERO).disk, None);
        assert_eq!(after.usage(&before, INTERVAL * 4).cpu, None);
        assert_eq!(memory("MemTotal: 8 kB\nMemFree: 4 kB"), None);
        assert_eq!(cpu("cpu 0 0"), None);
        assert_eq!(sectors("1 2 3"), None);
    }

    #[test]
    fn only_matching_monotonic_devices_contribute_to_rates() {
        let mut devices = Devices::from([
            ("a".into(), [16, 8]),
            ("b".into(), [8, 4]),
            ("c".into(), [12, 99]),
            ("d".into(), [1, 1]),
        ]);
        let before = devices.clone();
        devices.insert("a".into(), [21, 8]);
        devices.insert("b".into(), [12, 6]);
        devices.insert("c".into(), [1, 1]);
        devices.remove(Path::new("d"));
        devices.insert("e".into(), [1_000_000, 1_000_000]);
        assert_eq!(rates(&before, &devices, 1.0), Some([9.0, 2.0]));
        assert_eq!(rates(&before, &before, 1.0), Some([0.0, 0.0]));
        assert_eq!(rates(&before, &Devices::new(), 1.0), None);
    }

    #[test]
    fn history_averages_available_samples_and_expires_old_slots() {
        let mut window = Window::new(900, 4);
        let step = window.step_ms;
        let mut usage = Usage {
            cpu: Some(20.0),
            ..Usage::default()
        };
        window.record(4 * step, &usage);
        usage.cpu = Some(40.0);
        usage.disk = Some([2.0, 3.0]);
        window.record(4 * step + 3000, &usage);
        window.record(6 * step, &usage);
        let series = window.series(0, 6 * step);
        assert_eq!(series["cpu"], json!([null, 30.0, null, 40.0]));
        assert_eq!(series["io"], json!([null, 5.0, null, 5.0]));
        assert_eq!(
            window.series(0, 8 * step)["cpu"],
            json!([null, 40.0, null, null])
        );
        window.record(8 * step, &usage);
        assert_eq!(
            window.series(0, 8 * step)["cpu"],
            json!([null, 40.0, null, 40.0])
        );
    }

    #[test]
    fn history_uses_only_the_available_time_and_bounds_each_range() {
        let mut metrics = Metrics::new();
        assert!(metrics.snapshot(0, false).is_null());
        let sample = || Usage {
            cpu: Some(42.0),
            ..Usage::default()
        };
        metrics.record(0, sample());
        metrics.record(3000, sample());
        let recent = metrics.snapshot(3000, true);
        assert_eq!(recent["history"].as_array().unwrap().len(), 1);
        assert_eq!(recent["history"][0]["cpu"], json!([42.0, 42.0]));
        assert_eq!(metrics.snapshot(3000, false).get("history"), None);
        assert!(metrics.snapshot(13_000, true).is_null());

        let now = 8 * 24 * HOUR_MS;
        metrics.record(now, sample());
        let data = metrics.snapshot(now, true);
        let windows = data["history"].as_array().unwrap();
        assert_eq!(windows.len(), 3);
        for (window, (hours, count)) in windows.iter().zip([(1, 60), (24, 96), (168, 168)]) {
            assert_eq!(window["span_ms"], hours * HOUR_MS);
            let cpu = window["cpu"].as_array().unwrap();
            assert_eq!(cpu.len(), count);
            assert!(cpu[..count - 1].iter().all(Value::is_null));
            assert_eq!(cpu[count - 1], 42.0);
        }
        metrics.record(1000, sample());
        let reset = metrics.snapshot(1000, true);
        assert_eq!(reset["history"][0]["from_ms"], 1000);
        assert_eq!(reset["history"][0]["cpu"], json!([42.0]));
    }
}
