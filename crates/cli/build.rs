use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

fn main() {
    if let Some(log) = git(&["rev-parse", "--path-format=absolute", "--git-path", "logs/HEAD"]) {
        println!("cargo:rerun-if-changed={log}");
    }
    let commit = git(&["log", "-1", "--format=%h %cs"]).unwrap_or_else(|| "unknown".into());
    let target = std::env::var("TARGET").unwrap();
    println!("cargo:rustc-env=N6K_FUSION_BUILD={commit}, {target}");
}
