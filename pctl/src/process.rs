//! Linux process identity and lifecycle. PID files are hints, never sufficient
//! authority to signal a process.
use crate::error::{Error, Result};
use crate::model::ProcessInfo;
use crate::store::{read_json, write_json};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom, Write};
use std::net::{SocketAddrV4, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub struct Process {
    pub pid: u32,
    pub uptime: u64,
    fd: OwnedFd,
}

// Even with a pidfd, a child can exit and lose its /proc entries between
// reading stat and resolving exe or cwd. Keep other errors visible.
fn proc_entry<T>(result: std::io::Result<T>) -> Result<Option<T>> {
    match result {
        Err(e) if matches!(e.raw_os_error(), Some(libc::ENOENT | libc::ESRCH)) => Ok(None),
        other => Ok(Some(other?)),
    }
}

fn ticks(pid: u32) -> Result<Option<u64>> {
    let Some(stat) = proc_entry(fs::read_to_string(format!("/proc/{pid}/stat")))? else {
        return Ok(None);
    };
    // Fields after the final ')' start at state (#3), even for commands
    // whose names contain spaces and parentheses. starttime is field 22.
    let mut fields = stat
        .rsplit_once(')')
        .unwrap_or_default()
        .1
        .split_whitespace();
    if matches!(fields.next(), Some("Z" | "X")) {
        return Ok(None);
    }
    fields
        .nth(18)
        .and_then(|s| s.parse().ok())
        .map(Some)
        .ok_or_else(|| Error::Failed(format!("Cannot read start time for pid {pid}")))
}

fn uptime(start: u64) -> Result<u64> {
    // SAFETY: sysconf takes a constant selector and no pointers.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    let elapsed = fs::read_to_string("/proc/uptime")?
        .split_whitespace()
        .next()
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or_default();
    Ok((elapsed - start as f64 / hz as f64).max(0.0) as u64)
}

fn pin(pid: u32) -> Result<Option<OwnedFd>> {
    if pid <= 1 {
        return Ok(None);
    }
    // Pin the task *before* checking /proc; reusing a numeric PID cannot
    // redirect the subsequent signal to a different task.
    // SAFETY: pidfd_open returns a new file descriptor or -1.
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if raw < 0 {
        let e = std::io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::ESRCH) {
            return Ok(None);
        }
        return Err(e.into());
    }
    // SAFETY: the nonnegative descriptor is owned by this function.
    Ok(Some(unsafe { OwnedFd::from_raw_fd(raw as i32) }))
}

// /proc appends this suffix after an atomic executable upgrade or unlink.
fn matches_path(actual: &Path, expected: &Path) -> bool {
    actual == expected
        || actual
            .as_os_str()
            .as_encoded_bytes()
            .strip_suffix(b" (deleted)")
            == Some(expected.as_os_str().as_encoded_bytes())
}

pub fn inspect(dir: &Path, binary: &Path) -> Result<Option<Process>> {
    let Some(record): Option<ProcessInfo> = read_json(&dir.join("pid.json"))? else {
        return Ok(None);
    };
    if record.boot_id != fs::read_to_string("/proc/sys/kernel/random/boot_id")? {
        return Ok(None);
    }
    let pid = record.pid;
    let Some(fd) = pin(pid)? else {
        return Ok(None);
    };
    if ticks(pid)? != Some(record.start_ticks) {
        return Ok(None);
    }
    let Some(exe) = proc_entry(fs::read_link(format!("/proc/{pid}/exe")))? else {
        return Ok(None);
    };
    let Some(cwd) = proc_entry(fs::read_link(format!("/proc/{pid}/cwd")))? else {
        return Ok(None);
    };
    if !matches_path(&exe, binary) || cwd != dir {
        return Err(Error::Conflict(format!(
            "Identity mismatch for pid {pid}, refusing to signal"
        )));
    }
    Ok(Some(Process {
        pid,
        uptime: uptime(record.start_ticks)?,
        fd,
    }))
}

/// A running service can outlive its entire runtime directory. Only recover
/// a unique server for this home, never an arbitrary listener on its port.
pub fn inspect_service(home: &Path, binary: &Path, name: &str) -> Result<Option<Process>> {
    let dir = home.join(name);
    let uid = fs::metadata("/proc/self")?.uid();
    let is_server = |pid| -> Result<bool> {
        let path = std::path::PathBuf::from(format!("/proc/{pid}"));
        let Some(args) = proc_entry(fs::read(path.join("cmdline")))? else {
            return Ok(false);
        };
        if args.splitn(2, |&b| b == 0).nth(1) != Some(b"serve\0") {
            return Ok(false);
        }
        if fs::metadata(&path)?.uid() != uid
            || !matches_path(&fs::read_link(path.join("exe"))?, binary)
            || !matches_path(&fs::read_link(path.join("cwd"))?, &dir)
            || !fs::read(path.join("environ"))?
                .split(|&b| b == 0)
                .any(|var| {
                    var.strip_prefix(b"PCTL_HOME=") == Some(home.as_os_str().as_encoded_bytes())
                })
        {
            return Err(Error::Conflict(format!("Cannot verify {name} pid {pid}")));
        }
        Ok(true)
    };
    if let Some(task) = inspect(&dir, binary)? {
        if !is_server(task.pid)? {
            return Err(Error::Conflict(format!(
                "Wrong command for {name} pid {}",
                task.pid
            )));
        }
        return Ok(Some(task));
    }
    let mut found = None;
    for entry in fs::read_dir("/proc")? {
        let entry = entry?;
        let Some(pid) = entry.file_name().to_str().and_then(|s| s.parse().ok()) else {
            continue;
        };
        let path = entry.path();
        // This first check only filters candidates. Recheck after pinning.
        if !fs::read_link(path.join("cwd")).is_ok_and(|cwd| matches_path(&cwd, &dir)) {
            continue;
        }
        let Some(fd) = pin(pid)? else { continue };
        if !is_server(pid)? {
            continue;
        }
        let Some(start) = ticks(pid)? else { continue };
        if found.is_some() {
            return Err(Error::Conflict(format!(
                "Multiple {name} processes for this home"
            )));
        }
        found = Some(Process {
            pid,
            uptime: uptime(start)?,
            fd,
        });
    }
    Ok(found)
}

pub fn spawn(dir: &Path, command: &mut Command) -> Result<()> {
    fs::create_dir_all(dir)?;
    let output = OpenOptions::new()
        .append(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(dir.join("stdout.log"))?;
    command
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(output.try_clone()?)
        .stderr(output);
    // SAFETY: setsid is async-signal-safe. No allocation on the success path.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = command.spawn()?;
    let pid = child.id();
    let persist = || {
        let info = ProcessInfo {
            pid,
            start_ticks: ticks(pid)?.ok_or_else(|| {
                Error::Failed("Process exited immediately, see stdout.log".into())
            })?,
            boot_id: fs::read_to_string("/proc/sys/kernel/random/boot_id")?,
        };
        write_json(&dir.join("pid.json"), &info)
    };
    if let Err(error) = persist() {
        // Only the child we just created can be involved in a failed handoff.
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    }
    // The agent is long-lived. Reap each process it starts, without stealing
    // exit statuses from other commands or terminating children on shutdown.
    std::thread::spawn(move || child.wait());
    Ok(())
}

pub fn stop(dir: &Path, binary: &Path) -> Result<()> {
    stop_inspected(dir, inspect(dir, binary)?)
}

pub fn stop_inspected(dir: &Path, task: Option<Process>) -> Result<()> {
    if let Some(process) = task {
        // brpc RunUntilAskedToQuit handles SIGINT by default.
        // SAFETY: the owned pidfd is live and no siginfo pointer is supplied.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                process.fd.as_raw_fd(),
                libc::SIGINT,
                std::ptr::null::<libc::siginfo_t>(),
                0,
            )
        };
        if rc < 0 {
            let e = std::io::Error::last_os_error();
            if e.raw_os_error() != Some(libc::ESRCH) {
                return Err(e.into());
            }
        }
        let mut event = libc::pollfd {
            fd: process.fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: the pointer refers to a single live pollfd.
        let ready = unsafe { libc::poll(&mut event, 1, 15000) };
        if ready < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if ready == 0 || event.revents & (libc::POLLIN | libc::POLLHUP) == 0 {
            return Err(Error::Failed(format!(
                "Timed out waiting for pid {} to stop",
                process.pid
            )));
        }
    }
    let file = dir.join("pid.json");
    if file.try_exists()? {
        fs::remove_file(file)?;
    }
    Ok(())
}

fn health_response(input: impl Read) -> std::io::Result<bool> {
    // Both brpc and the console return a two-byte health response. Consume
    // the body without waiting for the server to close a persistent socket.
    let mut reader = BufReader::new(input.take(8192));
    let mut line = String::new();
    reader.read_line(&mut line)?;
    if !(line.starts_with("HTTP/1.1 200 ") || line.starts_with("HTTP/1.0 200 ")) {
        return Ok(false);
    }
    let mut length = None;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Ok(false);
        }
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse::<usize>().ok();
        }
    }
    if length != Some(2) {
        return Ok(false);
    }
    let mut body = [0; 2];
    reader.read_exact(&mut body)?;
    Ok(&body == b"OK")
}

pub fn healthy(addr: SocketAddrV4) -> bool {
    probe(addr, "/health")
}

pub fn probe(addr: SocketAddrV4, path: &str) -> bool {
    let probe = || -> std::io::Result<bool> {
        let timeout = Duration::from_millis(400);
        let mut stream = TcpStream::connect_timeout(&addr.into(), timeout)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
        )?;
        health_response(stream)
    };
    probe().unwrap_or(false)
}

pub fn wait_healthy(dir: &Path, binary: &Path, addr: SocketAddrV4, path: &str) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if inspect(dir, binary)?.is_none() {
            return Err(Error::Failed(format!(
                "{} exited before becoming healthy. Check {}/stdout.log",
                binary.display(),
                dir.display()
            )));
        }
        if probe(addr, path) {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(150));
    }
    Err(Error::Failed(format!("Health check timed out for {addr}")))
}

/// Limit both line count and byte count, even with a single unbroken log line.
pub const STARTUP_LINES: usize = 40;
pub const STARTUP_BYTES: usize = 8 * 1024;

pub fn tail(path: &Path, lines: usize) -> Result<String> {
    tail_from(path, lines, 0, 512 * 1024)
}

pub fn tail_from(path: &Path, lines: usize, offset: u64, max_bytes: u64) -> Result<String> {
    if !(1..=2000).contains(&lines) {
        return Err(Error::Invalid("Use --tail 1..2000".into()));
    }
    let mut file = match File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(String::new()),
        other => other?,
    };
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(Error::Invalid("Invalid log file".into()));
    }
    file.seek(SeekFrom::Start(
        meta.len().saturating_sub(max_bytes).max(offset),
    ))?;
    let mut bytes = Vec::new();
    file.take(max_bytes).read_to_end(&mut bytes)?;
    Ok(text_tail(
        &String::from_utf8_lossy(&bytes),
        lines,
        max_bytes as usize,
    ))
}

// Lossy UTF-8 decoding may expand a byte into a three-byte replacement.
pub(crate) fn text_tail(text: &str, lines: usize, max_bytes: usize) -> String {
    let mut start = text.len().saturating_sub(max_bytes);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    let mut last: Vec<_> = text[start..].lines().rev().take(lines).collect();
    last.reverse();
    last.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn health_requires_a_complete_success_response() {
        fn healthy(response: &str) -> bool {
            health_response(response.as_bytes()).unwrap_or(false)
        }
        assert!(healthy("HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nOK"));
        assert!(healthy(
            "HTTP/1.0 200 OK\r\nConnection: keep-alive\r\nContent-Length: 2\r\n\r\nOK"
        ));
        assert!(!healthy(
            "HTTP/1.1 503 Error\r\nContent-Length: 2\r\n\r\nOK"
        ));
        assert!(!healthy("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nNO"));
        assert!(!healthy("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nO"));
        assert!(!healthy("HTTP/1.1 200 OK\r\n\r\nOK"));
        assert!(!healthy("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nOK!"));
    }

    #[test]
    fn proc_reads_distinguish_process_exit_from_access_errors() {
        let read = |errno| proc_entry::<()>(Err(std::io::Error::from_raw_os_error(errno)));
        for errno in [libc::ENOENT, libc::ESRCH] {
            assert!(read(errno).unwrap().is_none());
        }
        assert!(
            matches!(read(libc::EACCES), Err(Error::Io(e)) if e.kind() == ErrorKind::PermissionDenied)
        );
    }

    #[test]
    fn inspection_rejects_pid_reuse_or_a_different_working_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let binary = std::env::current_exe().unwrap();
        let pid = std::process::id();
        let mut info = ProcessInfo {
            pid,
            boot_id: fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap(),
            start_ticks: ticks(pid).unwrap().unwrap() + 1,
        };
        let path = dir.join("pid.json");
        write_json(&path, &info).unwrap();
        assert!(inspect(dir, &binary).unwrap().is_none());
        info.start_ticks -= 1;
        write_json(&path, &info).unwrap();
        assert!(matches!(inspect(dir, &binary), Err(Error::Conflict(_))));
        info.boot_id = "old-boot".into();
        write_json(&path, &info).unwrap();
        assert!(inspect(dir, &binary).unwrap().is_none());
    }

    #[test]
    fn log_reads_are_bounded_and_do_not_follow_symlinks() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("test.log");
        fs::write(&path, vec![b'x'; 1024 * 1024]).unwrap();
        assert_eq!(tail(&path, 10).unwrap().len(), 512 * 1024);
        assert!(tail(&path, 2001).is_err());
        let alias = tmp.path().join("alias.log");
        std::os::unix::fs::symlink(path, &alias).unwrap();
        assert!(tail(&alias, 1).is_err());
    }
}
