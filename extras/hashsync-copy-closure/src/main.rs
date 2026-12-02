// Copyright 2026 Ricardo Correia
// SPDX-License-Identifier: GPL-3.0-or-later

//! Copy Nix store path closures between hosts over `hashsync ssh`, preserving
//! path signatures while pipelining `nix-store --serve` (ServeProto 2.5).

mod cli;
mod proto;

use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::io::{self, BufReader, BufWriter, Write};
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, ChildStdin, ChildStdout, Command, ExitCode, ExitStatus, Stdio};

use cli::{Action, Args, Mode};
use proto::{PathInfo, SpliceError};

const IO_BUF_SIZE: usize = 64 * 1024;

fn main() -> ExitCode {
    let args = match Args::parse(std::env::args_os().skip(1)) {
        Ok(Action::Help) => {
            println!("{}", cli::HELP);
            return ExitCode::SUCCESS;
        }
        Ok(Action::Version) => {
            println!("{}", cli::VERSION);
            return ExitCode::SUCCESS;
        }
        Ok(Action::Run(args)) => args,
        Err(msg) => {
            eprintln!("hashsync-copy-closure: {msg}");
            return ExitCode::from(2);
        }
    };

    match &args.mode {
        Mode::Pull { from } => run_copy(&args, Side::Remote(from), Side::Local),
        Mode::Push { to } => run_copy(&args, Side::Local, Side::Remote(to)),
        Mode::HostToHost { from, to } => host_to_host(&args, from, to),
    }
}

fn run_copy(args: &Args, src: Side<'_>, dst: Side<'_>) -> ExitCode {
    match copy(args, src, dst) {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("hashsync-copy-closure: {msg}");
            ExitCode::FAILURE
        }
    }
}

#[derive(Clone, Copy)]
enum Side<'a> {
    Local,
    Remote(&'a OsStr),
}

/// A spawned `nix-store --serve` (local, over `ssh`, or over `hashsync ssh`)
/// with buffered stdin/stdout pipes. Dropping closes pipes and reaps the child
/// unless ownership was transferred via `finish`, `fail`, or `into_parts`.
struct ServeProc {
    name: &'static str,
    child: Option<Child>,
    stdin: Option<BufWriter<ChildStdin>>,
    stdout: Option<BufReader<ChildStdout>>,
}

impl Drop for ServeProc {
    fn drop(&mut self) {
        self.stdin = None;
        self.stdout = None;
        if let Some(mut child) = self.child.take() {
            let _ = child.wait();
        }
    }
}

impl ServeProc {
    fn spawn<S: AsRef<OsStr>>(
        name: &'static str,
        program: &OsStr,
        args: &[S],
    ) -> Result<Self, String> {
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| format!("cannot start {name}: {e}"))?;
        let stdin = BufWriter::with_capacity(IO_BUF_SIZE, child.stdin.take().unwrap());
        let stdout = BufReader::with_capacity(IO_BUF_SIZE, child.stdout.take().unwrap());
        Ok(Self {
            name,
            child: Some(child),
            stdin: Some(stdin),
            stdout: Some(stdout),
        })
    }

    fn stdin(&mut self) -> &mut BufWriter<ChildStdin> {
        self.stdin.as_mut().expect("stdin still open")
    }

    fn stdout(&mut self) -> &mut BufReader<ChildStdout> {
        self.stdout.as_mut().expect("stdout still open")
    }

    /// Flush and close stdin so the child sees EOF after answering pending requests.
    fn close_stdin(&mut self) -> io::Result<()> {
        if let Some(mut stdin) = self.stdin.take() {
            stdin.flush()?;
        }
        Ok(())
    }

    /// Close remaining pipes and verify the child exited with status 0.
    fn finish(mut self) -> Result<(), String> {
        self.stdin = None;
        self.stdout = None;
        wait_child(self.name, self.child.take().expect("child still owned"))
    }

    /// Close pipes after an I/O or protocol failure, wait for the child, and
    /// prefer the child's non-zero exit status over a secondary pipe error.
    fn fail(mut self, err: String) -> String {
        self.stdin = None;
        self.stdout = None;
        match wait_child(self.name, self.child.take().expect("child still owned")) {
            Err(child_err) => child_err,
            Ok(()) => err,
        }
    }

    fn into_parts(
        mut self,
    ) -> (
        &'static str,
        Child,
        BufWriter<ChildStdin>,
        BufReader<ChildStdout>,
    ) {
        let child = self.child.take().expect("child still owned");
        let stdin = self.stdin.take().expect("stdin still open");
        let stdout = self.stdout.take().expect("stdout still open");
        (self.name, child, stdin, stdout)
    }
}

enum TransferErr {
    Source(String),
    Dest(String),
}

/// Resolve CLI path arguments via local `nix-store` (following symlinks,
/// trimming store subpaths, and respecting `nix.conf` / `NIX_STORE_DIR` /
/// `NIX_REMOTE`). On pull (`dst` is local), `--check-validity --print-invalid`
/// omits paths that are already valid locally; because the closure of a valid
/// store path is valid too, omitted paths need nothing copied and need not be
/// sent in `QueryClosure`, and empty output means nothing needs to be done.
fn resolve_roots(paths: &[OsString], dst_is_local: bool) -> Result<Vec<Vec<u8>>, String> {
    let flags: &[&str] = if dst_is_local {
        &["--check-validity", "--print-invalid", "--"]
    } else {
        &["--query", "--resolve", "--"]
    };
    let output = Command::new("nix-store")
        .args(flags)
        .args(paths)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .output()
        .map_err(|e| format!("cannot run nix-store: {e}"))?;
    if !output.status.success() {
        return Err(format_status("nix-store", output.status));
    }
    Ok(output
        .stdout
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect())
}

fn meta_session(args: &Args, side: Side<'_>) -> Result<ServeProc, String> {
    match side {
        Side::Local => ServeProc::spawn(
            "local nix-store --serve",
            OsStr::new("nix-store"),
            &["--serve"],
        ),
        Side::Remote(host) => {
            let argv = args.metadata_ssh_argv(host);
            ServeProc::spawn("ssh", &argv[0], &argv[1..])
        }
    }
}

fn nar_session(args: &Args, side: Side<'_>, write: bool) -> Result<ServeProc, String> {
    match side {
        Side::Local if write => ServeProc::spawn(
            "local nix-store --serve --write",
            OsStr::new("nix-store"),
            &["--serve", "--write"],
        ),
        Side::Local => ServeProc::spawn(
            "local nix-store --serve",
            OsStr::new("nix-store"),
            &["--serve"],
        ),
        Side::Remote(host) => {
            let hs_bin = local_hashsync_bin();
            let hs_args = args.hashsync_ssh_args(write, host);
            ServeProc::spawn("hashsync ssh", &hs_bin, &hs_args)
        }
    }
}

fn copy(args: &Args, src_side: Side<'_>, dst_side: Side<'_>) -> Result<(), String> {
    let roots = resolve_roots(&args.paths, matches!(dst_side, Side::Local))?;
    if roots.is_empty() {
        return Ok(());
    }

    // Step 1: Query closure on the source store (kept open for QueryPathInfos).
    let mut src_meta = meta_session(args, src_side)?;
    let src_name = src_meta.name;
    let closure = (|| -> Result<Vec<Vec<u8>>, String> {
        proto::write_handshake(src_meta.stdin())
            .and_then(|()| proto::write_query_closure(src_meta.stdin(), &roots))
            .and_then(|()| src_meta.stdin().flush())
            .map_err(|e| format!("writing QueryClosure to {src_name}: {e}"))?;
        proto::read_greeting(src_meta.stdout(), src_name)?;
        proto::read_bytes_list(src_meta.stdout())
            .map_err(|e| format!("reading QueryClosure response: {e}"))
    })();
    let closure = match closure {
        Ok(c) => c,
        Err(e) => return Err(src_meta.fail(e)),
    };

    // Step 2: Query which closure paths are already valid on the destination.
    let mut dst_meta = meta_session(args, dst_side)?;
    let dst_name = dst_meta.name;
    let valid = (|| -> Result<Vec<Vec<u8>>, String> {
        proto::write_handshake(dst_meta.stdin())
            .and_then(|()| proto::write_query_valid_paths(dst_meta.stdin(), &closure))
            .map_err(|e| format!("writing QueryValidPaths to {dst_name}: {e}"))?;
        dst_meta
            .close_stdin()
            .map_err(|e| format!("flushing QueryValidPaths to {dst_name}: {e}"))?;
        proto::read_greeting(dst_meta.stdout(), dst_name)?;
        let valid = proto::read_bytes_list(dst_meta.stdout())
            .map_err(|e| format!("reading QueryValidPaths response: {e}"))?;
        proto::expect_eof(dst_meta.stdout(), dst_name)?;
        Ok(valid)
    })();
    let valid = match valid {
        Ok(v) => {
            dst_meta.finish()?;
            v
        }
        Err(e) => return Err(dst_meta.fail(e)),
    };

    let missing = subtract_valid(&closure, &valid);
    if missing.is_empty() {
        return src_meta.finish();
    }

    // Step 3: Batch QueryPathInfos for all missing paths on the still-open source session.
    let infos = (|| -> Result<Vec<PathInfo>, String> {
        proto::write_query_path_infos(src_meta.stdin(), &missing)
            .map_err(|e| format!("writing QueryPathInfos to {src_name}: {e}"))?;
        src_meta
            .close_stdin()
            .map_err(|e| format!("flushing QueryPathInfos to {src_name}: {e}"))?;
        let infos = proto::read_path_infos(src_meta.stdout(), &missing)?;
        proto::expect_eof(src_meta.stdout(), src_name)?;
        Ok(infos)
    })();
    let infos = match infos {
        Ok(infos) => {
            src_meta.finish()?;
            infos
        }
        Err(e) => return Err(src_meta.fail(e)),
    };

    let ordered = proto::topo_sort(infos)?;
    report_copying(args, &ordered);

    // Step 4: Stream all missing NARs through fresh source and destination sessions.
    let src = nar_session(args, src_side, false)?;
    let dst = nar_session(args, dst_side, true)?;
    transfer(src, dst, &ordered)
}

/// Pipeline `DumpStorePath` from `src` into `AddToStoreNar` on `dst` for every
/// path in `ordered`. Runs `src` request writing and `dst` greeting/reply
/// draining concurrently so neither `--batch-stdin`/`--batch-stdout` nor large
/// path counts can deadlock.
fn transfer(src: ServeProc, dst: ServeProc, ordered: &[PathInfo]) -> Result<(), String> {
    let (src_name, src_child, mut src_stdin, mut src_stdout) = src.into_parts();
    let (dst_name, dst_child, mut dst_stdin, mut dst_stdout) = dst.into_parts();
    let count = ordered.len();

    let (transfer_res, src_write_res, dst_read_res) = std::thread::scope(|scope| {
        let src_writer = scope.spawn(|| -> Result<(), String> {
            proto::write_handshake(&mut src_stdin)
                .map_err(|e| format!("writing handshake to {src_name}: {e}"))?;
            for info in ordered {
                proto::write_dump_store_path(&mut src_stdin, &info.path)
                    .map_err(|e| format!("writing DumpStorePath to {src_name}: {e}"))?;
            }
            src_stdin
                .flush()
                .map_err(|e| format!("flushing requests to {src_name}: {e}"))?;
            drop(src_stdin);
            Ok(())
        });

        let dst_reader = scope.spawn(|| -> Result<(), String> {
            proto::read_greeting(&mut dst_stdout, dst_name)?;
            proto::read_import_replies(&mut dst_stdout, count)?;
            proto::expect_eof(&mut dst_stdout, dst_name)
        });

        // Drop `dst_stdin` and `src_stdout` before joining threads so both
        // children see EOF/EPIPE immediately even after an early error.
        let transfer_res = (|| -> Result<(), TransferErr> {
            proto::write_handshake(&mut dst_stdin)
                .map_err(|e| TransferErr::Dest(format!("writing handshake to {dst_name}: {e}")))?;
            proto::read_greeting(&mut src_stdout, src_name).map_err(TransferErr::Source)?;
            for info in ordered {
                proto::write_add_to_store_nar(&mut dst_stdin, info)
                    .map_err(|e| TransferErr::Dest(format!("writing AddToStoreNar: {e}")))?;
                proto::splice_exact(&mut src_stdout, &mut dst_stdin, info.nar_size).map_err(
                    |e| match e {
                        SpliceError::Write(w) => TransferErr::Dest(format!("writing NAR: {w}")),
                        other => TransferErr::Source(other.to_string()),
                    },
                )?;
            }
            dst_stdin
                .flush()
                .map_err(|e| TransferErr::Dest(format!("flushing {dst_name} stdin: {e}")))?;
            proto::expect_eof(&mut src_stdout, src_name).map_err(TransferErr::Source)?;
            Ok(())
        })();
        drop(dst_stdin);
        drop(src_stdout);

        let src_write_res = src_writer.join().expect("source writer panicked");
        let dst_read_res = dst_reader.join().expect("destination reader panicked");
        (transfer_res, src_write_res, dst_read_res)
    });

    let src_status = wait_child(src_name, src_child);
    let dst_status = wait_child(dst_name, dst_child);
    reconcile_transfer(
        transfer_res,
        src_status,
        dst_status,
        dst_read_res,
        src_write_res,
    )
}

fn host_to_host(args: &Args, from: &OsStr, to: &OsStr) -> ExitCode {
    let argv = args.host_to_host_ssh_argv(from, to);
    let status = match Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::null())
        .status()
    {
        Ok(status) => status,
        Err(e) => {
            eprintln!("hashsync-copy-closure: cannot start ssh: {e}");
            return ExitCode::FAILURE;
        }
    };
    if let Some(code) = status.code() {
        ExitCode::from(code as u8)
    } else if let Some(sig) = status.signal() {
        ExitCode::from(128u8.saturating_add(sig as u8))
    } else {
        ExitCode::FAILURE
    }
}

/// Prefer the exit error of whichever child caused a mid-transfer failure over
/// secondary `BrokenPipe` / unexpected-EOF errors.
fn reconcile_transfer(
    transfer_res: Result<(), TransferErr>,
    src_status: Result<(), String>,
    dst_status: Result<(), String>,
    dst_read_res: Result<(), String>,
    src_write_res: Result<(), String>,
) -> Result<(), String> {
    match transfer_res {
        Err(TransferErr::Dest(e)) => {
            dst_status?;
            src_status?;
            Err(e)
        }
        Err(TransferErr::Source(e)) => {
            src_status?;
            dst_status?;
            Err(e)
        }
        Ok(()) => {
            dst_status?;
            src_status?;
            dst_read_res?;
            src_write_res
        }
    }
}

fn report_copying(args: &Args, ordered: &[PathInfo]) {
    if args.quiet {
        return;
    }
    let total: u64 = ordered
        .iter()
        .fold(0, |acc, i| acc.saturating_add(i.nar_size));
    let noun = if ordered.len() == 1 { "path" } else { "paths" };
    eprintln!(
        "Copying {} {noun} ({})...",
        ordered.len(),
        cli::format_bytes(total, !args.no_human_readable)
    );
}

fn subtract_valid(closure: &[Vec<u8>], valid: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let valid_set: HashSet<&[u8]> = valid.iter().map(Vec::as_slice).collect();
    closure
        .iter()
        .filter(|p| !valid_set.contains(p.as_slice()))
        .cloned()
        .collect()
}

/// Find the sibling `hashsync` installed next to this binary (e.g. inside the
/// Nix package's `$out/bin`), falling back to `hashsync` on `PATH`.
fn local_hashsync_bin() -> OsString {
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join("hashsync");
        if sibling.is_file() {
            return sibling.into_os_string();
        }
    }
    OsString::from("hashsync")
}

fn wait_child(name: &str, mut child: Child) -> Result<(), String> {
    let status = child
        .wait()
        .map_err(|e| format!("waiting for {name}: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format_status(name, status))
    }
}

fn format_status(name: &str, status: ExitStatus) -> String {
    if let Some(code) = status.code() {
        format!("{name} exited with status {code}")
    } else if let Some(sig) = status.signal() {
        format!("{name} killed by signal {sig}")
    } else {
        format!("{name} failed ({status})")
    }
}
