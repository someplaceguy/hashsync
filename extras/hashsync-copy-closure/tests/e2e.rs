// Copyright 2026 Ricardo Correia
// SPDX-License-Identifier: GPL-3.0-or-later

//! Hermetic end-to-end tests for `hashsync-copy-closure`.
//!
//! Runs with `harness = false` so this test binary also acts as the mock
//! `nix-store`, `ssh`, and `hashsync` executables invoked by
//! `hashsync-copy-closure`, exercising the real ServeProto 2.5 wire protocol
//! (including `--batch-stdin`/`--batch-stdout` buffering and early rejections)
//! with zero external tools or Nix daemon required.

use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

const SERVE_MAGIC_1: u64 = 0x390c_9deb;
const SERVE_MAGIC_2: u64 = 0x5452_eecb;
const SERVER_VERSION: u64 = 0x0207;

const CMD_QUERY_VALID_PATHS: u64 = 1;
const CMD_QUERY_PATH_INFOS: u64 = 2;
const CMD_DUMP_STORE_PATH: u64 = 3;
const CMD_QUERY_CLOSURE: u64 = 7;
const CMD_ADD_TO_STORE_NAR: u64 = 9;

fn main() -> ExitCode {
    let args: Vec<OsString> = std::env::args_os().collect();
    if let Some(flag) = args.get(1).and_then(|s| s.to_str()) {
        match flag {
            "--mock-nix-store" => return mock_nix_store(&args[2..]),
            "--mock-ssh" => return mock_ssh(&args[2..]),
            "--mock-hashsync" => return mock_hashsync(&args[2..]),
            _ => {}
        }
    }

    let tests: &[(&str, fn())] = &[
        (
            "pull_transfers_missing_in_topo_order_preserving_sigs_and_ca",
            pull_transfers_missing_in_topo_order_preserving_sigs_and_ca,
        ),
        (
            "pull_delegates_path_resolution_to_nix_store_and_rejects_non_store",
            pull_delegates_path_resolution_to_nix_store_and_rejects_non_store,
        ),
        (
            "pull_fast_path_skips_ssh_when_locally_valid",
            pull_fast_path_skips_ssh_when_locally_valid,
        ),
        (
            "pull_broken_pipe_reports_local_reject_cleanly",
            pull_broken_pipe_reports_local_reject_cleanly,
        ),
        (
            "pull_quiet_and_no_human_readable_and_options",
            pull_quiet_and_no_human_readable_and_options,
        ),
        (
            "push_transfers_missing_under_batched_stdout_and_resolves_via_nix_store",
            push_transfers_missing_under_batched_stdout_and_resolves_via_nix_store,
        ),
        (
            "push_empty_missing_skips_hashsync",
            push_empty_missing_skips_hashsync,
        ),
        (
            "push_invalid_local_path_fails_before_ssh",
            push_invalid_local_path_fails_before_ssh,
        ),
        (
            "push_remote_reject_fails_cleanly",
            push_remote_reject_fails_cleanly,
        ),
        (
            "host_to_host_forwards_raw_paths_and_propagates_exit_code",
            host_to_host_forwards_raw_paths_and_propagates_exit_code,
        ),
    ];

    for (name, f) in tests {
        f();
        eprintln!("test e2e::{name} ... ok");
    }
    eprintln!("e2e: {} passed", tests.len());
    ExitCode::SUCCESS
}

// ---------------------------------------------------------------------------
// Test fixture & store-state serialization
// ---------------------------------------------------------------------------

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "hashsync-copy-closure-e2e-{}-{}-{label}",
            std::process::id(),
            id
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone)]
struct StoreEntry {
    path: String,
    deriver: String,
    refs: Vec<String>,
    nar_hash: String,
    ca: String,
    sigs: Vec<String>,
    nar_bytes: Vec<u8>,
}

struct Env {
    tmp: TempDir,
    bin_dir: PathBuf,
    local_dir: PathBuf,
    remote_dir: PathBuf,
    log_dir: PathBuf,
}

impl Env {
    fn new(label: &str) -> Self {
        let tmp = TempDir::new(label);
        let bin_dir = tmp.path().join("bin");
        let local_dir = tmp.path().join("local-store");
        let remote_dir = tmp.path().join("remote-store");
        let log_dir = tmp.path().join("logs");
        for d in [&bin_dir, &local_dir, &remote_dir, &log_dir] {
            fs::create_dir_all(d).unwrap();
        }

        // Copy the real binary into bin_dir so its sibling `hashsync` is our mock.
        let src_bin = Path::new(env!("CARGO_BIN_EXE_hashsync-copy-closure"));
        let dst_bin = bin_dir.join("hashsync-copy-closure");
        fs::copy(src_bin, &dst_bin).unwrap();
        fs::set_permissions(&dst_bin, fs::Permissions::from_mode(0o755)).unwrap();

        let self_exe = std::env::current_exe().unwrap();
        write_wrapper(
            &bin_dir.join("nix-store"),
            &self_exe,
            "--mock-nix-store",
            &local_dir,
            &log_dir,
        );
        write_wrapper(
            &bin_dir.join("ssh"),
            &self_exe,
            "--mock-ssh",
            &remote_dir,
            &log_dir,
        );
        write_wrapper(
            &bin_dir.join("hashsync"),
            &self_exe,
            "--mock-hashsync",
            &remote_dir,
            &log_dir,
        );

        Self {
            tmp,
            bin_dir,
            local_dir,
            remote_dir,
            log_dir,
        }
    }

    fn seed_entry(store_dir: &Path, e: &StoreEntry) {
        let key = sanitize_key(&e.path);
        let entry_dir = store_dir.join("entries").join(key);
        fs::create_dir_all(&entry_dir).unwrap();
        fs::write(entry_dir.join("path"), &e.path).unwrap();
        fs::write(entry_dir.join("deriver"), &e.deriver).unwrap();
        fs::write(entry_dir.join("refs"), e.refs.join("\n")).unwrap();
        fs::write(entry_dir.join("nar_hash"), &e.nar_hash).unwrap();
        fs::write(entry_dir.join("ca"), &e.ca).unwrap();
        fs::write(entry_dir.join("sigs"), e.sigs.join("\n")).unwrap();
        fs::write(entry_dir.join("nar"), &e.nar_bytes).unwrap();
    }

    fn set_reject_path(store_dir: &Path, path: &str) {
        fs::write(store_dir.join("reject"), path).unwrap();
    }

    fn run(&self, args: &[&str]) -> std::process::Output {
        Command::new(self.bin_dir.join("hashsync-copy-closure"))
            .args(args)
            .current_dir(self.tmp.path())
            .env("PATH", &self.bin_dir)
            .output()
            .unwrap()
    }

    fn run_os(&self, args: &[OsString]) -> std::process::Output {
        Command::new(self.bin_dir.join("hashsync-copy-closure"))
            .args(args)
            .current_dir(self.tmp.path())
            .env("PATH", &self.bin_dir)
            .output()
            .unwrap()
    }

    fn read_imported(store_dir: &Path) -> Vec<String> {
        let p = store_dir.join("imported.log");
        match fs::read_to_string(p) {
            Ok(s) => s.lines().map(ToOwned::to_owned).collect(),
            Err(_) => Vec::new(),
        }
    }

    fn read_log(&self, name: &str) -> Vec<String> {
        match fs::read_to_string(self.log_dir.join(name)) {
            Ok(s) => s.lines().map(ToOwned::to_owned).collect(),
            Err(_) => Vec::new(),
        }
    }

    fn has_entry(store_dir: &Path, path: &str) -> bool {
        store_dir
            .join("entries")
            .join(sanitize_key(path))
            .join("nar")
            .is_file()
    }

    fn read_entry_field(store_dir: &Path, path: &str, field: &str) -> Vec<u8> {
        fs::read(
            store_dir
                .join("entries")
                .join(sanitize_key(path))
                .join(field),
        )
        .unwrap()
    }
}

fn write_wrapper(path: &Path, self_exe: &Path, role: &str, store_dir: &Path, log_dir: &Path) {
    let script = format!(
        "#!/bin/sh\nexec '{}' '{}' '{}' '{}' \"$@\"\n",
        self_exe.display(),
        role,
        store_dir.display(),
        log_dir.display()
    );
    fs::write(path, script).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn sanitize_key(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.as_bytes() {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn sample_entries() -> (StoreEntry, StoreEntry, StoreEntry, StoreEntry) {
    let valid_base = StoreEntry {
        path: "/nix/store/00000000000000000000000000000000-already".into(),
        deriver: String::new(),
        refs: vec![],
        nar_hash: "sha256:0000000000000000000000000000000000000000000000000000".into(),
        ca: String::new(),
        sigs: vec![],
        nar_bytes: vec![0x11; 64],
    };
    let dep = StoreEntry {
        path: "/nix/store/11111111111111111111111111111111-dep".into(),
        deriver: "/nix/store/dddddddddddddddddddddddddddddddd-dep.drv".into(),
        refs: vec![
            "/nix/store/00000000000000000000000000000000-already".into(),
            "/nix/store/11111111111111111111111111111111-dep".into(), // self-ref
        ],
        nar_hash: "sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73".into(),
        ca: "fixed:r:sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73".into(),
        sigs: vec!["cache.nixos.org-1:sig-dep".into()],
        nar_bytes: (0..(150 * 1024)).map(|i| (i % 251) as u8).collect(),
    };
    let mid = StoreEntry {
        path: "/nix/store/22222222222222222222222222222222-mid".into(),
        deriver: String::new(),
        refs: vec!["/nix/store/11111111111111111111111111111111-dep".into()],
        nar_hash: "sha256:021bscw8f21i7c1xlmiqy8mndh8yvl7n16gg25d6dbshl42lpi46".into(),
        ca: String::new(),
        sigs: vec!["cache.nixos.org-1:sig-mid".into()],
        nar_bytes: vec![0x22; 4096],
    };
    let top = StoreEntry {
        path: "/nix/store/33333333333333333333333333333333-top".into(),
        deriver: "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-top.drv".into(),
        refs: vec![
            "/nix/store/11111111111111111111111111111111-dep".into(),
            "/nix/store/22222222222222222222222222222222-mid".into(),
            "/nix/store/33333333333333333333333333333333-top".into(),
        ],
        nar_hash: "sha256:1zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz".into(),
        ca: String::new(),
        sigs: vec![
            "cache.nixos.org-1:sig-top-1".into(),
            "extra-1:sig-top-2".into(),
        ],
        nar_bytes: vec![0x33; 1024],
    };
    (valid_base, dep, mid, top)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

fn pull_transfers_missing_in_topo_order_preserving_sigs_and_ca() {
    let env = Env::new("pull-ok");
    let (valid_base, dep, mid, top) = sample_entries();
    for e in [&valid_base, &dep, &mid, &top] {
        Env::seed_entry(&env.remote_dir, e);
    }
    Env::seed_entry(&env.local_dir, &valid_base);

    let out = env.run(&["--from", "builder", &top.path]);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("Copying 3 paths (155.00 KiB)..."),
        "stderr: {stderr}"
    );

    // Strict dependency-first import order, skipping `valid_base`.
    assert_eq!(
        Env::read_imported(&env.local_dir),
        vec![dep.path.clone(), mid.path.clone(), top.path.clone()]
    );
    for e in [&dep, &mid, &top] {
        assert_eq!(
            Env::read_entry_field(&env.local_dir, &e.path, "nar"),
            e.nar_bytes
        );
        assert_eq!(
            Env::read_entry_field(&env.local_dir, &e.path, "nar_hash"),
            e.nar_hash.as_bytes()
        );
        assert_eq!(
            Env::read_entry_field(&env.local_dir, &e.path, "sigs"),
            e.sigs.join("\n").as_bytes()
        );
        assert_eq!(
            Env::read_entry_field(&env.local_dir, &e.path, "ca"),
            e.ca.as_bytes()
        );
        assert_eq!(
            Env::read_entry_field(&env.local_dir, &e.path, "deriver"),
            e.deriver.as_bytes()
        );
    }

    // Exactly 1 metadata SSH call and 1 hashsync ssh call.
    assert_eq!(env.read_log("ssh.log").len(), 1);
    let hs_log = env.read_log("hashsync.log");
    assert_eq!(hs_log.len(), 1);
    assert!(hs_log[0].contains("--profile nix"), "{}", hs_log[0]);
    assert!(
        hs_log[0].contains("--batch-stdin --batch-stdout"),
        "{}",
        hs_log[0]
    );
    assert!(
        hs_log[0].contains("--ssh ssh -o ControlPath=none"),
        "{}",
        hs_log[0]
    );
}

fn pull_delegates_path_resolution_to_nix_store_and_rejects_non_store() {
    let env = Env::new("pull-resolve");
    let (valid_base, dep, mid, top) = sample_entries();
    for e in [&valid_base, &dep, &mid, &top] {
        Env::seed_entry(&env.remote_dir, e);
    }
    Env::seed_entry(&env.local_dir, &valid_base);

    // Raw paths (dangling symlink, subpath, trailing slash, plus an already-valid path)
    // must reach `nix-store --check-validity --print-invalid --` unchanged, and only
    // its resolved invalid stdout lines become `QueryClosure` roots.
    symlink(
        format!("{}/bin/app", top.path),
        env.tmp.path().join("result"),
    )
    .unwrap();
    let mid_subpath = format!("{}/lib/libmid.so", mid.path);
    let dep_trailing = format!("{}/", dep.path);

    let out = env.run(&[
        "--from",
        "builder",
        &valid_base.path,
        "./result",
        &mid_subpath,
        &dep_trailing,
    ]);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        env.read_log("nix-store-resolve.log"),
        vec![format!(
            "--check-validity --print-invalid -- {} ./result {mid_subpath} {dep_trailing}",
            valid_base.path
        )]
    );
    assert_eq!(
        env.read_log("query-closure.log"),
        vec![format!("{} {} {}", top.path, mid.path, dep.path)]
    );
    assert_eq!(
        Env::read_imported(&env.local_dir),
        vec![dep.path.clone(), mid.path.clone(), top.path.clone()]
    );

    // Non-store path fails in `nix-store` before spawning ssh or hashsync.
    let env2 = Env::new("pull-non-store");
    let out2 = env2.run(&["--from", "builder", "/etc/passwd"]);
    assert!(!out2.status.success());
    let stderr2 = String::from_utf8_lossy(&out2.stderr);
    assert!(
        stderr2.contains("not in the Nix store"),
        "stderr: {stderr2}"
    );
    assert!(env2.read_log("ssh.log").is_empty());
    assert!(env2.read_log("hashsync.log").is_empty());
}

fn pull_fast_path_skips_ssh_when_locally_valid() {
    let env = Env::new("pull-fast");
    let (valid_base, _, _, _) = sample_entries();
    Env::seed_entry(&env.local_dir, &valid_base);

    let subpath = format!("{}/bin/tool", valid_base.path);
    let out = env.run(&["--from", "builder", &subpath]);
    assert!(out.status.success());
    assert_eq!(
        env.read_log("nix-store-resolve.log"),
        vec![format!("--check-validity --print-invalid -- {subpath}")]
    );
    assert!(env.read_log("ssh.log").is_empty());
    assert!(env.read_log("hashsync.log").is_empty());
}

fn pull_broken_pipe_reports_local_reject_cleanly() {
    let env = Env::new("pull-reject");
    let (valid_base, mut dep, mid, top) = sample_entries();
    dep.nar_bytes = vec![0xaa; 256 * 1024];
    for e in [&valid_base, &dep, &mid, &top] {
        Env::seed_entry(&env.remote_dir, e);
    }
    Env::seed_entry(&env.local_dir, &valid_base);
    Env::set_reject_path(&env.local_dir, &dep.path);

    let out = env.run(&["--from", "builder", &top.path]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("local nix-store --serve --write exited with status 1"),
        "stderr: {stderr}"
    );
}

fn pull_quiet_and_no_human_readable_and_options() {
    let env = Env::new("pull-opts");
    let (valid_base, dep, _, _) = sample_entries();
    Env::seed_entry(&env.remote_dir, &valid_base);
    Env::seed_entry(&env.remote_dir, &dep);
    Env::seed_entry(&env.local_dir, &valid_base);

    let out = env.run(&[
        "--from",
        "builder",
        "--profile",
        "custom",
        "--wait",
        "--no-human-readable",
        &dep.path,
    ]);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("Copying 1 path (153600 B)..."),
        "stderr: {stderr}"
    );
    let hs_log = env.read_log("hashsync.log");
    assert!(hs_log[0].contains("--profile custom"), "{}", hs_log[0]);
    assert!(hs_log[0].contains("--wait"), "{}", hs_log[0]);

    // With -q, progress line is suppressed.
    let env2 = Env::new("pull-quiet");
    Env::seed_entry(&env2.remote_dir, &valid_base);
    Env::seed_entry(&env2.remote_dir, &dep);
    Env::seed_entry(&env2.local_dir, &valid_base);
    let out2 = env2.run(&["--from", "builder", "-q", &dep.path]);
    assert!(out2.status.success());
    assert!(
        !String::from_utf8_lossy(&out2.stderr).contains("Copying"),
        "stderr: {}",
        String::from_utf8_lossy(&out2.stderr)
    );
}

fn push_transfers_missing_under_batched_stdout_and_resolves_via_nix_store() {
    let env = Env::new("push-ok");
    let (valid_base, dep, mid, top) = sample_entries();
    for e in [&valid_base, &dep, &mid, &top] {
        Env::seed_entry(&env.local_dir, e);
    }
    symlink(&top.path, env.tmp.path().join("result")).unwrap();
    Env::seed_entry(&env.remote_dir, &valid_base);

    let out = env.run(&["--to", "server", "./result"]);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("Copying 3 paths (155.00 KiB)..."),
        "stderr: {stderr}"
    );
    assert_eq!(
        env.read_log("nix-store-resolve.log"),
        vec!["--query --resolve -- ./result".to_owned()]
    );
    assert_eq!(env.read_log("query-closure.log"), vec![top.path.clone()]);

    assert_eq!(
        Env::read_imported(&env.remote_dir),
        vec![dep.path.clone(), mid.path.clone(), top.path.clone()]
    );
    for e in [&dep, &mid, &top] {
        assert!(Env::has_entry(&env.remote_dir, &e.path));
        assert_eq!(
            Env::read_entry_field(&env.remote_dir, &e.path, "nar"),
            e.nar_bytes
        );
        assert_eq!(
            Env::read_entry_field(&env.remote_dir, &e.path, "nar_hash"),
            e.nar_hash.as_bytes()
        );
        assert_eq!(
            Env::read_entry_field(&env.remote_dir, &e.path, "sigs"),
            e.sigs.join("\n").as_bytes()
        );
        assert_eq!(
            Env::read_entry_field(&env.remote_dir, &e.path, "ca"),
            e.ca.as_bytes()
        );
    }

    assert_eq!(env.read_log("ssh.log").len(), 1);
    let hs_log = env.read_log("hashsync.log");
    assert_eq!(hs_log.len(), 1);
    assert!(hs_log[0].contains("--server-profile nix"), "{}", hs_log[0]);
    assert!(hs_log[0].contains("--dedup-stdin"), "{}", hs_log[0]);
    assert!(
        hs_log[0].contains("--batch-stdin --batch-stdout"),
        "{}",
        hs_log[0]
    );
    assert!(
        hs_log[0].contains("--ssh ssh -o ControlPath=none"),
        "{}",
        hs_log[0]
    );
}

fn push_empty_missing_skips_hashsync() {
    let env = Env::new("push-empty");
    let (valid_base, _, _, _) = sample_entries();
    Env::seed_entry(&env.local_dir, &valid_base);
    Env::seed_entry(&env.remote_dir, &valid_base);

    let out = env.run(&["--to", "server", &valid_base.path]);
    assert!(out.status.success());
    assert_eq!(env.read_log("ssh.log").len(), 1);
    assert!(env.read_log("hashsync.log").is_empty());
}

fn push_invalid_local_path_fails_before_ssh() {
    let env = Env::new("push-invalid");
    let out = env.run(&[
        "--to",
        "server",
        "/nix/store/99999999999999999999999999999999-missing",
    ]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("local nix-store --serve exited with status 1"),
        "stderr: {stderr}"
    );
    assert!(env.read_log("ssh.log").is_empty());
    assert!(env.read_log("hashsync.log").is_empty());
}

fn push_remote_reject_fails_cleanly() {
    let env = Env::new("push-reject");
    let (valid_base, mut dep, mid, top) = sample_entries();
    dep.nar_bytes = vec![0xbb; 256 * 1024];
    for e in [&valid_base, &dep, &mid, &top] {
        Env::seed_entry(&env.local_dir, e);
    }
    Env::seed_entry(&env.remote_dir, &valid_base);
    Env::set_reject_path(&env.remote_dir, &dep.path);

    let out = env.run(&["--to", "server", &top.path]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("hashsync ssh exited with status 1"),
        "stderr: {stderr}"
    );
}

fn host_to_host_forwards_raw_paths_and_propagates_exit_code() {
    let env = Env::new("h2h");
    fs::write(env.remote_dir.join("h2h-exit"), b"42").unwrap();

    // Forward relative/non-store/non-UTF-8 paths verbatim so `server` resolves them.
    let odd_path = OsString::from_vec(b"./odd 'name' \xff".to_vec());
    let out = env.run_os(&[
        OsString::from("--from"),
        OsString::from("builder"),
        OsString::from("--to"),
        OsString::from("server"),
        OsString::from("--wait"),
        OsString::from("--profile"),
        OsString::from("alt"),
        OsString::from("--"),
        odd_path,
    ]);
    assert_eq!(out.status.code(), Some(42));
    let recorded = fs::read(env.log_dir.join("ssh-h2h.raw")).unwrap();
    assert_eq!(
        recorded,
        b"exec 'hashsync-copy-closure' '--from' 'builder' '--profile' 'alt' '--wait' '--' './odd '\\''name'\\'' \xff'"
    );
    let ssh_log = env.read_log("ssh.log");
    assert_eq!(ssh_log.len(), 1);
    assert!(
        ssh_log[0].contains("-o ClearAllForwardings=yes -o RemoteCommand=none -A -T -x server "),
        "{}",
        ssh_log[0]
    );
}

// ---------------------------------------------------------------------------
// Mock subprocess implementations (invoked via wrapper scripts in tempdir/bin)
// ---------------------------------------------------------------------------

fn append_log(log_dir: &Path, file: &str, line: &str) {
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_dir.join(file))
        .unwrap();
    writeln!(f, "{line}").unwrap();
}

fn join_os(args: &[OsString]) -> String {
    args.iter()
        .map(|s| String::from_utf8_lossy(s.as_bytes()).into_owned())
        .collect::<Vec<_>>()
        .join(" ")
}

fn mock_ssh(args: &[OsString]) -> ExitCode {
    let store_dir = Path::new(&args[0]);
    let log_dir = Path::new(&args[1]);
    let ssh_args = &args[2..];

    append_log(log_dir, "ssh.log", &join_os(ssh_args));

    let remote_cmd = ssh_args.last().expect("ssh missing remote command");
    if remote_cmd
        .as_bytes()
        .starts_with(b"exec 'hashsync-copy-closure'")
    {
        assert!(ssh_args.iter().any(|a| a == "-A"), "missing -A");
        fs::write(log_dir.join("ssh-h2h.raw"), remote_cmd.as_bytes()).unwrap();
        let code = fs::read_to_string(store_dir.join("h2h-exit"))
            .ok()
            .and_then(|s| s.trim().parse::<u8>().ok())
            .unwrap_or(0);
        return ExitCode::from(code);
    }

    assert_eq!(remote_cmd.as_bytes(), b"exec 'nix-store' '--serve'");
    serve_loop(store_dir, log_dir, false)
}

fn mock_hashsync(args: &[OsString]) -> ExitCode {
    let store_dir = Path::new(&args[0]);
    let log_dir = Path::new(&args[1]);
    let hs_args = &args[2..];

    append_log(log_dir, "hashsync.log", &join_os(hs_args));

    let sep = hs_args
        .iter()
        .position(|a| a == "--")
        .expect("missing -- in hashsync ssh");
    let cmd = &hs_args[sep + 2..]; // after `-- HOST`
    let write_allowed = cmd.iter().any(|a| a == "--write");
    assert_eq!(cmd[0], "nix-store");
    assert_eq!(cmd[1], "--serve");

    // Simulate `--batch-stdin --batch-stdout` by buffering stdout until the
    // remote serve command exits (and on pull, buffering stdin until EOF too).
    let self_exe = std::env::current_exe().unwrap();
    let mut remote_args: Vec<OsString> = vec![
        OsString::from("--mock-nix-store"),
        store_dir.as_os_str().to_os_string(),
        log_dir.as_os_str().to_os_string(),
        OsString::from("--serve"),
    ];
    if write_allowed {
        remote_args.push(OsString::from("--write"));
    }

    let mut child = Command::new(self_exe)
        .args(&remote_args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();

    let mut child_stdin = child.stdin.take().unwrap();
    let mut child_stdout = child.stdout.take().unwrap();

    let stdout_buf = std::thread::scope(|scope| {
        let reader = scope.spawn(move || {
            let mut out = Vec::new();
            let _ = child_stdout.read_to_end(&mut out);
            out
        });

        if !write_allowed {
            let mut req = Vec::new();
            let _ = io::stdin().read_to_end(&mut req);
            let _ = child_stdin.write_all(&req);
        } else {
            let _ = io::copy(&mut io::stdin().lock(), &mut child_stdin);
        }
        drop(child_stdin);
        reader.join().unwrap()
    });

    let status = child.wait().unwrap();
    let _ = io::stdout().write_all(&stdout_buf);
    let _ = io::stdout().flush();
    ExitCode::from(status.code().unwrap_or(1) as u8)
}

fn mock_nix_store(args: &[OsString]) -> ExitCode {
    let store_dir = Path::new(&args[0]);
    let log_dir = Path::new(&args[1]);
    let nix_args = &args[2..];

    let is_check_validity = nix_args.len() >= 3
        && nix_args[0] == "--check-validity"
        && nix_args[1] == "--print-invalid"
        && nix_args[2] == "--";
    let is_query_resolve = nix_args.len() >= 3
        && nix_args[0] == "--query"
        && nix_args[1] == "--resolve"
        && nix_args[2] == "--";

    if is_check_validity || is_query_resolve {
        append_log(log_dir, "nix-store-resolve.log", &join_os(nix_args));
        let mut out = io::stdout().lock();
        for arg in &nix_args[3..] {
            let resolved = match mock_follow_to_store_path(arg) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("error: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let valid = store_dir
                .join("entries")
                .join(sanitize_key(&resolved))
                .join("nar")
                .is_file();
            if is_query_resolve || !valid {
                writeln!(out, "{resolved}").unwrap();
            }
        }
        return ExitCode::SUCCESS;
    }

    if nix_args.first().map(OsString::as_os_str) == Some(OsStr::new("--serve")) {
        let write_allowed = nix_args.iter().any(|a| a == "--write");
        return serve_loop(store_dir, log_dir, write_allowed);
    }

    eprintln!("mock nix-store: unexpected args {nix_args:?}");
    ExitCode::FAILURE
}

/// Minimal mock of `nix-store`'s `followLinksToStorePath` for hermetic e2e tests.
fn mock_follow_to_store_path(arg: &OsStr) -> Result<String, String> {
    let mut path = PathBuf::from(arg);
    if !path.is_absolute() {
        path = std::env::current_dir().unwrap().join(path);
    }
    loop {
        let s = path.to_string_lossy();
        if let Some(rest) = s.strip_prefix("/nix/store/") {
            let entry = rest.split('/').next().unwrap_or("");
            if !entry.is_empty() {
                return Ok(format!("/nix/store/{entry}"));
            }
        }
        if fs::symlink_metadata(&path)
            .map(|m| m.file_type().is_symlink())
            .unwrap_or(false)
        {
            let target = fs::read_link(&path).unwrap();
            path = if target.is_absolute() {
                target
            } else {
                path.parent().unwrap_or(Path::new("/")).join(target)
            };
        } else {
            return Err(format!("path '{}' is not in the Nix store", path.display()));
        }
    }
}

fn load_entries(store_dir: &Path) -> HashMap<String, StoreEntry> {
    let mut map = HashMap::new();
    let entries_dir = store_dir.join("entries");
    let Ok(rd) = fs::read_dir(entries_dir) else {
        return map;
    };
    for ent in rd.flatten() {
        let d = ent.path();
        let Ok(path) = fs::read_to_string(d.join("path")) else {
            continue;
        };
        let deriver = fs::read_to_string(d.join("deriver")).unwrap_or_default();
        let refs: Vec<String> = fs::read_to_string(d.join("refs"))
            .unwrap_or_default()
            .lines()
            .filter(|l| !l.is_empty())
            .map(ToOwned::to_owned)
            .collect();
        let nar_hash = fs::read_to_string(d.join("nar_hash")).unwrap_or_default();
        let ca = fs::read_to_string(d.join("ca")).unwrap_or_default();
        let sigs: Vec<String> = fs::read_to_string(d.join("sigs"))
            .unwrap_or_default()
            .lines()
            .filter(|l| !l.is_empty())
            .map(ToOwned::to_owned)
            .collect();
        let nar_bytes = fs::read(d.join("nar")).unwrap_or_default();
        map.insert(
            path.clone(),
            StoreEntry {
                path,
                deriver,
                refs,
                nar_hash,
                ca,
                sigs,
                nar_bytes,
            },
        );
    }
    map
}

fn compute_closure(store_dir: &Path, roots: &[String]) -> Result<Vec<String>, String> {
    let entries = load_entries(store_dir);
    let mut visited = HashSet::new();
    let mut stack: Vec<String> = roots.to_vec();
    let mut out = Vec::new();
    while let Some(p) = stack.pop() {
        if !visited.insert(p.clone()) {
            continue;
        }
        let ent = entries
            .get(&p)
            .ok_or_else(|| format!("path '{p}' is not valid"))?;
        out.push(p);
        for r in &ent.refs {
            if !visited.contains(r) {
                stack.push(r.clone());
            }
        }
    }
    Ok(out)
}

fn serve_loop(store_dir: &Path, log_dir: &Path, write_allowed: bool) -> ExitCode {
    let mut r = BufReader::new(io::stdin().lock());
    let mut w = BufWriter::new(io::stdout().lock());

    let magic = match read_u64(&mut r) {
        Ok(v) => v,
        Err(_) => return ExitCode::FAILURE,
    };
    if magic != SERVE_MAGIC_1 {
        eprintln!("mock serve: bad magic 0x{magic:x}");
        return ExitCode::FAILURE;
    }
    write_u64(&mut w, SERVE_MAGIC_2).unwrap();
    write_u64(&mut w, SERVER_VERSION).unwrap();
    w.flush().unwrap();
    let client_ver = read_u64(&mut r).unwrap();
    assert_eq!(client_ver, 0x0205);

    let reject = fs::read_to_string(store_dir.join("reject")).ok();

    loop {
        let cmd = match read_u64(&mut r) {
            Ok(v) => v,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("mock serve: read cmd error: {e}");
                return ExitCode::FAILURE;
            }
        };

        match cmd {
            CMD_QUERY_CLOSURE => {
                let _include_outputs = read_u64(&mut r).unwrap();
                let paths = read_strings(&mut r).unwrap();
                append_log(log_dir, "query-closure.log", &paths.join(" "));
                let closure = match compute_closure(store_dir, &paths) {
                    Ok(c) => c,
                    Err(e) => {
                        eprintln!("mock serve: {e}");
                        return ExitCode::FAILURE;
                    }
                };
                write_strings(&mut w, &closure).unwrap();
            }
            CMD_QUERY_VALID_PATHS => {
                let _lock = read_u64(&mut r).unwrap();
                let _sub = read_u64(&mut r).unwrap();
                let paths = read_strings(&mut r).unwrap();
                let entries = load_entries(store_dir);
                let valid: Vec<String> = paths
                    .into_iter()
                    .filter(|p| entries.contains_key(p))
                    .collect();
                write_strings(&mut w, &valid).unwrap();
            }
            CMD_QUERY_PATH_INFOS => {
                let paths = read_strings(&mut r).unwrap();
                let entries = load_entries(store_dir);
                for p in paths {
                    if let Some(e) = entries.get(&p) {
                        write_str(&mut w, &e.path).unwrap();
                        write_str(&mut w, &e.deriver).unwrap();
                        write_strings(&mut w, &e.refs).unwrap();
                        write_u64(&mut w, e.nar_bytes.len() as u64).unwrap();
                        write_u64(&mut w, e.nar_bytes.len() as u64).unwrap();
                        write_str(&mut w, &e.nar_hash).unwrap();
                        write_str(&mut w, &e.ca).unwrap();
                        write_strings(&mut w, &e.sigs).unwrap();
                    }
                }
                write_str(&mut w, "").unwrap();
            }
            CMD_DUMP_STORE_PATH => {
                let path = read_str(&mut r).unwrap();
                let entries = load_entries(store_dir);
                let e = entries.get(&path).expect("DumpStorePath missing path");
                if w.write_all(&e.nar_bytes).is_err() {
                    return ExitCode::FAILURE;
                }
            }
            CMD_ADD_TO_STORE_NAR => {
                assert!(write_allowed, "AddToStoreNar without --write");
                let path = read_str(&mut r).unwrap();
                let deriver = read_str(&mut r).unwrap();
                let nar_hash = read_str(&mut r).unwrap();
                let refs = read_strings(&mut r).unwrap();
                let reg_time = read_u64(&mut r).unwrap();
                let nar_size = read_u64(&mut r).unwrap();
                let ultimate = read_u64(&mut r).unwrap();
                let sigs = read_strings(&mut r).unwrap();
                let ca = read_str(&mut r).unwrap();

                assert_eq!(reg_time, 0);
                assert_eq!(ultimate, 0);
                assert!(
                    nar_hash.starts_with("sha256:"),
                    "expected sha256:<nix32> narHash passed verbatim, got {nar_hash}"
                );

                if reject.as_deref() == Some(path.as_str()) {
                    eprintln!("mock serve: rejecting '{path}' (untrusted)");
                    return ExitCode::FAILURE;
                }

                // Like real Nix, verify all non-self references are already valid!
                let entries = load_entries(store_dir);
                for ref_path in &refs {
                    if ref_path != &path && !entries.contains_key(ref_path) {
                        eprintln!("mock serve: missing dependency '{ref_path}' for '{path}'");
                        return ExitCode::FAILURE;
                    }
                }

                let mut nar_bytes = vec![0u8; nar_size as usize];
                if r.read_exact(&mut nar_bytes).is_err() {
                    eprintln!("mock serve: truncated NAR for '{path}'");
                    return ExitCode::FAILURE;
                }

                Env::seed_entry(
                    store_dir,
                    &StoreEntry {
                        path: path.clone(),
                        deriver,
                        refs,
                        nar_hash,
                        ca,
                        sigs,
                        nar_bytes,
                    },
                );
                let mut log = fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(store_dir.join("imported.log"))
                    .unwrap();
                writeln!(log, "{path}").unwrap();

                write_u64(&mut w, 1).unwrap();
            }
            other => {
                eprintln!("mock serve: unknown cmd {other}");
                return ExitCode::FAILURE;
            }
        }
        if w.flush().is_err() {
            return ExitCode::FAILURE;
        }
    }
}

fn write_u64(w: &mut impl Write, v: u64) -> io::Result<()> {
    w.write_all(&v.to_le_bytes())
}

fn read_u64(r: &mut impl Read) -> io::Result<u64> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}

fn write_str(w: &mut impl Write, s: &str) -> io::Result<()> {
    let b = s.as_bytes();
    write_u64(w, b.len() as u64)?;
    w.write_all(b)?;
    let rem = b.len() % 8;
    if rem != 0 {
        w.write_all(&[0u8; 8][..8 - rem])?;
    }
    Ok(())
}

fn read_str(r: &mut impl Read) -> io::Result<String> {
    let len = read_u64(r)? as usize;
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    let rem = len % 8;
    if rem != 0 {
        let mut pad = [0u8; 8];
        r.read_exact(&mut pad[..8 - rem])?;
    }
    Ok(String::from_utf8(buf).unwrap())
}

fn write_strings(w: &mut impl Write, items: &[String]) -> io::Result<()> {
    write_u64(w, items.len() as u64)?;
    for item in items {
        write_str(w, item)?;
    }
    Ok(())
}

fn read_strings(r: &mut impl Read) -> io::Result<Vec<String>> {
    let n = read_u64(r)? as usize;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(read_str(r)?);
    }
    Ok(out)
}
