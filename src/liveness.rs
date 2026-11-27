//! Wrapper liveness identity (SPEC §6): pid + /proc start time + boot id.
//!
//! A recorded wrapper is alive iff the stored boot id equals the current boot
//! id AND the pid exists AND that pid's /proc start time equals the stored
//! one. A bare `kill(pid, 0)` is insufficient (pid reuse) and is only used as
//! the non-Linux dev fallback.

use std::fs;

#[derive(Clone, Debug)]
pub struct Liveness {
    pub pid: i32,
    pub start_ticks: u64,
    pub boot_id: String,
}

pub fn current() -> Liveness {
    let pid = std::process::id() as i32;
    Liveness {
        pid,
        start_ticks: proc_start_ticks(pid).unwrap_or(0),
        boot_id: boot_id(),
    }
}

impl Liveness {
    pub fn is_alive(&self) -> bool {
        if cfg!(target_os = "linux") {
            !self.boot_id.is_empty()
                && self.boot_id == boot_id()
                && proc_start_ticks(self.pid) == Some(self.start_ticks)
        } else {
            // macOS best-effort dev fallback only; not a supported platform.
            unsafe { libc::kill(self.pid, 0) == 0 }
        }
    }
}

/// Kernel boot id from /proc/sys/kernel/random/boot_id; empty when unreadable.
fn boot_id() -> String {
    fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

/// Field 22 of /proc/<pid>/stat (starttime, clock ticks since boot). The comm
/// field (2) may contain spaces and parens, so parse after the last ')'.
fn proc_start_ticks(pid: i32) -> Option<u64> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let after = &stat[stat.rfind(')')? + 1..];
    // `after` starts at field 3 (state); starttime is field 22 → index 19 here.
    after.split_whitespace().nth(19)?.parse().ok()
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn current_process_is_alive() {
        let me = current();
        assert!(me.start_ticks > 0);
        assert!(!me.boot_id.is_empty());
        assert!(me.is_alive());
    }

    #[test]
    fn pid_reuse_and_reboot_detected_as_dead() {
        let me = current();
        let reused_pid = Liveness {
            start_ticks: me.start_ticks + 1,
            ..me.clone()
        };
        assert!(!reused_pid.is_alive());
        let rebooted = Liveness {
            boot_id: "0000-dead-beef".into(),
            ..me.clone()
        };
        assert!(!rebooted.is_alive());
        let nonexistent = Liveness {
            pid: 0x3ffffff,
            start_ticks: 1,
            ..me
        };
        assert!(!nonexistent.is_alive());
    }
}
