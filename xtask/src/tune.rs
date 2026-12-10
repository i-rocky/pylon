use std::process::Command;

const SYSCTL_SETTINGS: &[(&str, &str)] = &[
    ("net.ipv4.tcp_rmem", "4096 4096 4194304"),
    ("net.ipv4.tcp_wmem", "4096 4096 4194304"),
    ("net.core.somaxconn", "65535"),
    ("net.ipv4.tcp_max_syn_backlog", "65535"),
    ("net.core.netdev_max_backlog", "10000"),
    ("net.ipv4.tcp_max_orphans", "262144"),
    ("net.ipv4.tcp_migrate_req", "1"),
    ("fs.file-max", "12000500"),
    ("fs.nr_open", "20000500"),
];

pub fn run(args: &[String]) -> Result<(), String> {
    let dry_run = args.iter().any(|a| a == "--dry-run");
    for &(key, val) in SYSCTL_SETTINGS {
        let assignment = format!("{key}={val}");
        if dry_run {
            println!("sysctl -w {assignment}");
            continue;
        }
        let status = Command::new("sysctl")
            .args(["-w", &assignment])
            .status()
            .map_err(|e| format!("failed to run sysctl -w {assignment}: {e}"))?;
        if !status.success() {
            return Err(format!("sysctl -w {assignment} exited with {status}"));
        }
    }
    println!(
        "Set ulimit -n >= target connection count per process (e.g. 2000000) in the unit file."
    );
    Ok(())
}
