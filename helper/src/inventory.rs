//! A fixed, read-only inspection. Never execute a program found in a workspace
//! or turn text sent by the peer into a command.
use std::collections::HashMap;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use serde::Serialize;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(3);
const PROGRAMS: &[(&str, &str)] = &[
    ("curl", "--version"),
    ("tar", "--version"),
    ("unzip", "-v"),
    ("git", "--version"),
    ("make", "--version"),
    ("Xvfb", ""),
    ("ffmpeg", "-version"),
    ("pdftotext", "-v"),
];

#[derive(Serialize)]
struct Program {
    name: &'static str,
    path: Option<String>,
    package: Option<String>,
    version: Option<String>,
    status: &'static str,
}

fn command(path: &str) -> Command {
    let mut cmd = Command::new(path);
    cmd.env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("LC_ALL", "C")
        .current_dir("/")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    cmd
}

// Xvfb prints a display number only once it has bound the display. On
// WSLg the executable can exist while the socket directory is read-only.
pub async fn display_works() -> bool {
    // Avoid Xvfb scanning thousands of unusable displays on a read-only mount.
    // SAFETY: the path is a static, nul-terminated C string.
    if Path::new("/tmp/.X11-unix").is_dir()
        && unsafe { libc::access(c"/tmp/.X11-unix".as_ptr(), libc::W_OK) } != 0
    {
        return false;
    }
    let Ok(mut child) = command("/usr/bin/Xvfb")
        .args([
            "-displayfd",
            "1",
            "-nolisten",
            "tcp",
            "-screen",
            "0",
            "640x480x24",
        ])
        .stdout(Stdio::piped())
        .spawn()
    else {
        return false;
    };
    let mut out = child.stdout.take().expect("piped");
    let ready = matches!(timeout(LIMIT, out.read_u8()).await, Ok(Ok(b'0'..=b'9')));
    // Give Xvfb a chance to remove its display lock and socket.
    if let Some(pid) = child.id() {
        // SAFETY: this child is still ours and has not been reaped.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
        if timeout(Duration::from_secs(1), child.wait()).await.is_err() {
            let _ = child.kill().await;
        }
    }
    ready
}

async fn query(args: &[&str]) -> String {
    // A partial result is useful when one of the requested files has no owner.
    match timeout(LIMIT, command("/usr/bin/dpkg-query").args(args).output()).await {
        Ok(Ok(out)) => String::from_utf8(out.stdout).unwrap_or_default(),
        _ => String::new(),
    }
}

async fn owners(programs: &mut [Program]) {
    let mut paths = vec!["-S"];
    paths.extend(programs.iter().filter_map(|p| p.path.as_deref()));
    if paths.len() == 1 {
        return;
    }
    // On merged-/usr systems dpkg may still record /bin/tar. Only use
    // that spelling when both directories are the same.
    let merged = Path::new("/bin")
        .canonicalize()
        .is_ok_and(|p| p == Path::new("/usr/bin"));
    if merged {
        paths.extend(
            programs
                .iter()
                .filter_map(|p| p.path.as_deref()?.strip_prefix("/usr")),
        );
    }
    let found = query(&paths).await;
    let packages: HashMap<_, _> = found
        .lines()
        .filter_map(|line| line.split_once(": "))
        .map(|(pkg, path)| (path, pkg))
        .collect();
    if packages.is_empty() {
        return;
    }
    let mut args = vec!["-W", "-f=${binary:Package}\\t${Version}\\n"];
    args.extend(packages.values().copied());
    let result = query(&args).await;
    let versions: HashMap<_, _> = result
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .collect();
    for entry in programs {
        let Some(path) = entry.path.as_deref() else {
            continue;
        };
        if let Some(pkg) = packages
            .get(path)
            .or_else(|| packages.get(path.strip_prefix("/usr")?))
        {
            entry.package = Some(pkg.to_string());
            entry.version = versions.get(pkg).map(|v| v.to_string());
        }
    }
}

async fn inspect(name: &'static str, arg: &str) -> Program {
    let file = format!("/usr/bin/{name}");
    let mut entry = Program {
        name,
        path: None,
        package: None,
        version: None,
        status: "missing",
    };
    if !Path::new(&file).is_file() {
        return entry;
    }
    let ok = if name == "Xvfb" {
        display_works().await
    } else {
        matches!(timeout(LIMIT, command(&file).arg(arg).stdout(Stdio::null()).status()).await, Ok(Ok(s)) if s.success())
    };
    entry.status = if ok { "ready" } else { "failed" };
    entry.path = Some(file);
    entry
}

pub async fn report() -> anyhow::Result<String> {
    let checks: Vec<_> = PROGRAMS
        .iter()
        .map(|&(name, arg)| tokio::spawn(inspect(name, arg)))
        .collect();
    let mut programs = Vec::new();
    for check in checks {
        programs.push(check.await?);
    }
    let apt = Path::new("/usr/bin/apt-get").is_file() && Path::new("/usr/bin/dpkg-query").is_file();
    if apt {
        owners(&mut programs).await;
    }
    Ok(serde_json::json!({
        "helper_version": env!("CARGO_PKG_VERSION"),
        "apt": apt,
        "programs": programs,
    })
    .to_string())
}
