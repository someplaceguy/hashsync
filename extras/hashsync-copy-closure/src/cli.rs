// Copyright 2026 Ricardo Correia
// SPDX-License-Identifier: GPL-3.0-or-later

//! Command-line parsing, option validation, SSH shell splitting/quoting,
//! subprocess argv construction, and human-readable byte formatting.

use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::{OsStrExt, OsStringExt};

pub const VERSION: &str = concat!("hashsync-copy-closure ", env!("CARGO_PKG_VERSION"));

pub const HELP: &str = "\
Copy Nix store path closures between hosts over hashsync ssh, preserving path
signatures while pipelining nix-store --serve.

Usage:
  hashsync-copy-closure [OPTIONS] --from [USER@]HOST [--] PATH...
  hashsync-copy-closure [OPTIONS] --to [USER@]HOST [--] PATH...
  hashsync-copy-closure [OPTIONS] --from [USER@]HOST --to [USER@]HOST [--] PATH...

Transfer options:
      --from [USER@]HOST         Pull store paths from HOST (default: this host)
      --to [USER@]HOST           Push store paths to HOST (default: this host)
  -h, --help                     Print help
  -V, --version                  Print version

Forwarded hashsync ssh options:
      --profile NAME             Local hashsync profile (default: nix with --from)
      --config PATH              Local hashsync config file (replaces --profile)
      --server-profile NAME      Remote hashsync profile (default: nix with --to)
      --server-config PATH       Remote hashsync config file (replaces --server-profile)
      --ssh CMD                  SSH command (default: ssh; appends -o ControlPath=none for
                                 hashsync; override with -S or -o ControlPath in CMD)
  -l USER                        Log in as USER on the remote host (not with --from + --to)
      --hashsync-path PATH       Remote hashsync executable
      --wait                     Wait for the complete hash list before streaming
      --no-update                Skip pre- and post-transfer index updates
      --scan-immutable           Rescan completed immutable roots during index update
      --compact                  Compact updated indexes after the transfer
      --lookahead SIZE           Scanner lookahead size
      --negative-cache SIZE      Scanner negative-cache size
      --probe-threads N          Scanner probe thread count
      --compression-level N      zstd compression level (0-19)
      --no-compression-long      Disable zstd long-distance matching
      --compression-threads N    zstd worker thread count
      --spool-limit SIZE         Maximum spooled bytes per stream (or unlimited)
      --no-sender-cache          Do not cache hash lists on the sender
  -q, --quiet                    Suppress progress notes and summaries
      --no-human-readable        Print byte counts in whole bytes

With both --from and --to, the destination host pulls from the source using
your forwarded SSH agent (ssh -A). --ssh applies locally to connect to the
destination (and -l cannot be used with both --from and --to); all other options
are forwarded to hashsync-copy-closure on the destination (so --profile/--config
apply on the destination, and --server-profile/--server-config apply on the
source).";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Help,
    Version,
    Run(Box<Args>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mode {
    Pull { from: OsString },
    Push { to: OsString },
    HostToHost { from: OsString, to: OsString },
}

/// Parsed `--ssh` command: executable plus its option words.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SshProgram {
    pub executable: Vec<u8>,
    pub options: Vec<Vec<u8>>,
}

impl SshProgram {
    pub fn default_ssh() -> Self {
        Self {
            executable: b"ssh".to_vec(),
            options: Vec::new(),
        }
    }

    pub fn parse(text: &[u8]) -> Result<Self, String> {
        let mut words = shell_split(text)?.into_iter();
        let Some(executable) = words.next() else {
            return Err("empty command".into());
        };
        Ok(Self {
            executable,
            options: words.collect(),
        })
    }
}

/// Long options accepted and forwarded verbatim as `--flag VALUE` to `hashsync ssh`.
const FORWARDED_VALUE_OPTS: &[&str] = &[
    "--hashsync-path",
    "--lookahead",
    "--negative-cache",
    "--probe-threads",
    "--compression-level",
    "--compression-threads",
    "--spool-limit",
];

/// Long flags accepted and forwarded verbatim as `--flag` to `hashsync ssh`.
const FORWARDED_FLAGS: &[&str] = &[
    "--wait",
    "--no-update",
    "--scan-immutable",
    "--compact",
    "--no-compression-long",
    "--no-sender-cache",
];

/// `hashsync ssh` options controlled by `hashsync-copy-closure` itself.
const MANAGED_LONG_OPTS: &[&str] = &[
    "--dedup-stdin",
    "--dedup-stdout",
    "--no-shell",
    "--no-stdin",
    "--batch-stdin",
    "--batch-stdout",
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Args {
    pub mode: Mode,
    pub paths: Vec<OsString>,
    pub ssh: SshProgram,
    pub ssh_raw: Option<OsString>,
    pub login: Option<OsString>,
    pub profile: Option<OsString>,
    pub config: Option<OsString>,
    pub server_profile: Option<OsString>,
    pub server_config: Option<OsString>,
    pub forwarded_flags: Vec<&'static str>,
    pub forwarded_opts: Vec<(&'static str, OsString)>,
    pub quiet: bool,
    pub no_human_readable: bool,
}

impl Args {
    pub fn parse<I, T>(iter: I) -> Result<Action, String>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString>,
    {
        let mut iter = iter.into_iter().map(Into::into);
        let mut from: Option<OsString> = None;
        let mut to: Option<OsString> = None;
        let mut paths: Vec<OsString> = Vec::new();
        let mut ssh_raw: Option<OsString> = None;
        let mut login: Option<OsString> = None;
        let mut profile: Option<OsString> = None;
        let mut config: Option<OsString> = None;
        let mut server_profile: Option<OsString> = None;
        let mut server_config: Option<OsString> = None;
        let mut forwarded_flags: Vec<&'static str> = Vec::new();
        let mut forwarded_opts: Vec<(&'static str, OsString)> = Vec::new();
        let mut quiet = false;
        let mut no_human_readable = false;

        while let Some(arg) = iter.next() {
            let bytes = arg.as_bytes();
            if bytes == b"--" {
                paths.extend(iter);
                break;
            }
            if bytes.starts_with(b"--") {
                let (flag_bytes, eq_val) = match bytes.iter().position(|&b| b == b'=') {
                    Some(pos) => (
                        &bytes[..pos],
                        Some(OsStr::from_bytes(&bytes[pos + 1..]).to_owned()),
                    ),
                    None => (bytes, None),
                };
                let mut take_val = |opt: &str| -> Result<OsString, String> {
                    if let Some(v) = eq_val.clone() {
                        Ok(v)
                    } else {
                        iter.next()
                            .ok_or_else(|| format!("option '{opt}' requires a value"))
                    }
                };
                let reject_val = |opt: &str| -> Result<(), String> {
                    if eq_val.is_some() {
                        Err(format!("option '{opt}' does not take a value"))
                    } else {
                        Ok(())
                    }
                };
                match flag_bytes {
                    b"--help" => {
                        reject_val("--help")?;
                        return Ok(Action::Help);
                    }
                    b"--version" => {
                        reject_val("--version")?;
                        return Ok(Action::Version);
                    }
                    b"--from" => from = Some(take_val("--from")?),
                    b"--to" => to = Some(take_val("--to")?),
                    b"--profile" => profile = Some(take_val("--profile")?),
                    b"--config" => config = Some(take_val("--config")?),
                    b"--server-profile" => server_profile = Some(take_val("--server-profile")?),
                    b"--server-config" => server_config = Some(take_val("--server-config")?),
                    b"--ssh" => ssh_raw = Some(take_val("--ssh")?),
                    b"--quiet" => {
                        reject_val("--quiet")?;
                        quiet = true;
                    }
                    b"--no-human-readable" => {
                        reject_val("--no-human-readable")?;
                        no_human_readable = true;
                    }
                    _ => {
                        if let Some(&opt) = FORWARDED_VALUE_OPTS
                            .iter()
                            .find(|&&o| o.as_bytes() == flag_bytes)
                        {
                            let val = take_val(opt)?;
                            set_opt(&mut forwarded_opts, opt, val);
                        } else if let Some(&flag) = FORWARDED_FLAGS
                            .iter()
                            .find(|&&f| f.as_bytes() == flag_bytes)
                        {
                            reject_val(flag)?;
                            set_flag(&mut forwarded_flags, flag);
                        } else if MANAGED_LONG_OPTS
                            .iter()
                            .any(|&m| m.as_bytes() == flag_bytes)
                        {
                            return Err(format!(
                                "option '{}' is managed by hashsync-copy-closure and cannot be set",
                                String::from_utf8_lossy(flag_bytes)
                            ));
                        } else {
                            return Err(format!(
                                "unknown option '{}'",
                                String::from_utf8_lossy(flag_bytes)
                            ));
                        }
                    }
                }
            } else if bytes.len() > 1 && bytes[0] == b'-' {
                let mut i = 1;
                while i < bytes.len() {
                    match bytes[i] {
                        b'h' => return Ok(Action::Help),
                        b'V' => return Ok(Action::Version),
                        b'q' => {
                            quiet = true;
                            i += 1;
                        }
                        b'l' => {
                            let val = if i + 1 < bytes.len() {
                                OsStr::from_bytes(&bytes[i + 1..]).to_owned()
                            } else {
                                iter.next()
                                    .ok_or_else(|| "option '-l' requires a value".to_owned())?
                            };
                            login = Some(val);
                            break;
                        }
                        b's' | b'n' => {
                            let ch = bytes[i] as char;
                            return Err(format!(
                                "option '-{ch}' is managed by hashsync-copy-closure and cannot be set"
                            ));
                        }
                        other => {
                            return Err(format!(
                                "unknown option '-{}'",
                                String::from_utf8_lossy(&[other])
                            ));
                        }
                    }
                }
            } else {
                paths.push(arg);
            }
        }

        if let Some(ref host) = from {
            check_host("--from", host)?;
        }
        if let Some(ref host) = to {
            check_host("--to", host)?;
        }
        let mode = match (from, to) {
            (Some(from), None) => Mode::Pull { from },
            (None, Some(to)) => Mode::Push { to },
            (Some(from), Some(to)) => Mode::HostToHost { from, to },
            (None, None) => {
                return Err("specify --from HOST, --to HOST, or both (see --help)".into());
            }
        };
        if paths.is_empty() {
            return Err("at least one store path is required (see --help)".into());
        }
        if matches!(mode, Mode::HostToHost { .. }) && login.is_some() {
            return Err(
                "option '-l' cannot be used with both --from and --to; specify USER@HOST instead"
                    .into(),
            );
        }
        if let Some(ref user) = login
            && user.is_empty()
        {
            return Err("option '-l' requires a non-empty user name".into());
        }
        if profile.is_some() && config.is_some() {
            return Err("options '--profile' and '--config' cannot be used together".into());
        }
        if server_profile.is_some() && server_config.is_some() {
            return Err(
                "options '--server-profile' and '--server-config' cannot be used together".into(),
            );
        }
        if forwarded_flags.contains(&"--no-update")
            && (forwarded_flags.contains(&"--compact")
                || forwarded_flags.contains(&"--scan-immutable"))
        {
            return Err(
                "option '--no-update' cannot be used with '--compact' or '--scan-immutable'".into(),
            );
        }
        let ssh = match &ssh_raw {
            Some(raw) => SshProgram::parse(raw.as_bytes())
                .map_err(|e| format!("invalid '--ssh' command: {e}"))?,
            None => SshProgram::default_ssh(),
        };

        Ok(Action::Run(Box::new(Args {
            mode,
            paths,
            ssh,
            ssh_raw,
            login,
            profile,
            config,
            server_profile,
            server_config,
            forwarded_flags,
            forwarded_opts,
            quiet,
            no_human_readable,
        })))
    }

    /// Build the local argv for the small metadata `ssh` session (`nix-store --serve`).
    /// Does not pass `-o ControlPath=none`, so OpenSSH `ControlMaster` can be reused.
    pub fn metadata_ssh_argv(&self, host: &OsStr) -> Vec<OsString> {
        let mut argv = Vec::with_capacity(self.ssh.options.len() + 12);
        argv.push(OsString::from_vec(self.ssh.executable.clone()));
        for opt in ["-o", "ClearAllForwardings=yes", "-o", "RemoteCommand=none"] {
            argv.push(OsString::from(opt));
        }
        for opt in &self.ssh.options {
            argv.push(OsString::from_vec(opt.clone()));
        }
        argv.push(OsString::from("-T"));
        argv.push(OsString::from("-x"));
        if let Some(ref user) = self.login {
            push_opt(&mut argv, "-l", user);
        }
        argv.push(host.to_os_string());
        argv.push(OsString::from_vec(remote_command(&[
            b"nix-store",
            b"--serve",
        ])));
        argv
    }

    /// Build the arguments to `hashsync` (`ssh ... -- HOST nix-store --serve [--write]`).
    pub fn hashsync_ssh_args(&self, is_push: bool, host: &OsStr) -> Vec<OsString> {
        let mut args = vec![OsString::from("ssh")];
        push_profile_or_config(
            &mut args,
            "--profile",
            "--config",
            self.profile.as_deref(),
            self.config.as_deref(),
            if is_push {
                None
            } else {
                Some(OsStr::new("nix"))
            },
        );
        push_profile_or_config(
            &mut args,
            "--server-profile",
            "--server-config",
            self.server_profile.as_deref(),
            self.server_config.as_deref(),
            if is_push {
                Some(OsStr::new("nix"))
            } else {
                None
            },
        );
        if is_push {
            args.push(OsString::from("--dedup-stdin"));
        }
        args.push(OsString::from("--no-shell"));
        args.push(OsString::from("--batch-stdin"));
        args.push(OsString::from("--batch-stdout"));
        push_opt(&mut args, "--ssh", &self.hashsync_ssh_cmd());

        if let Some(ref user) = self.login {
            push_opt(&mut args, "-l", user);
        }
        self.push_common_forwarded(&mut args);

        args.push(OsString::from("--"));
        args.push(host.to_os_string());
        args.push(OsString::from("nix-store"));
        args.push(OsString::from("--serve"));
        if is_push {
            args.push(OsString::from("--write"));
        }
        args
    }

    /// Build the local argv for host-to-host copies (`--from SRC --to DST`):
    /// `ssh -A ... DST "exec 'hashsync-copy-closure' '--from' 'SRC' ... '--' 'PATH'..."`.
    pub fn host_to_host_ssh_argv(&self, from: &OsStr, to: &OsStr) -> Vec<OsString> {
        let mut remote_args = vec![
            OsString::from("hashsync-copy-closure"),
            OsString::from("--from"),
            from.to_os_string(),
        ];
        push_profile_or_config(
            &mut remote_args,
            "--profile",
            "--config",
            self.profile.as_deref(),
            self.config.as_deref(),
            None,
        );
        push_profile_or_config(
            &mut remote_args,
            "--server-profile",
            "--server-config",
            self.server_profile.as_deref(),
            self.server_config.as_deref(),
            None,
        );
        self.push_common_forwarded(&mut remote_args);
        remote_args.push(OsString::from("--"));
        remote_args.extend(self.paths.iter().cloned());

        let slices: Vec<&[u8]> = remote_args.iter().map(|s| s.as_bytes()).collect();
        let cmd = remote_command(&slices);

        let mut argv = Vec::with_capacity(self.ssh.options.len() + 10);
        argv.push(OsString::from_vec(self.ssh.executable.clone()));
        for opt in ["-o", "ClearAllForwardings=yes", "-o", "RemoteCommand=none"] {
            argv.push(OsString::from(opt));
        }
        for opt in &self.ssh.options {
            argv.push(OsString::from_vec(opt.clone()));
        }
        argv.push(OsString::from("-A"));
        argv.push(OsString::from("-T"));
        argv.push(OsString::from("-x"));
        argv.push(to.to_os_string());
        argv.push(OsString::from_vec(cmd));
        argv
    }

    /// `--ssh` value passed to `hashsync ssh`: appends `-o ControlPath=none`
    /// because a shared `ControlMaster` connection slows down deduplicated
    /// streams (verification round trips wait behind bulk stream data). Under
    /// OpenSSH's first-value-wins rule, an earlier `-S` or `-o ControlPath=...`
    /// in the user's `--ssh` command still takes precedence.
    fn hashsync_ssh_cmd(&self) -> OsString {
        match &self.ssh_raw {
            None => OsString::from("ssh -o ControlPath=none"),
            Some(raw) => {
                let mut bytes = raw.as_bytes().to_vec();
                bytes.extend_from_slice(b" -o ControlPath=none");
                OsString::from_vec(bytes)
            }
        }
    }

    fn push_common_forwarded(&self, out: &mut Vec<OsString>) {
        if self.quiet {
            out.push(OsString::from("-q"));
        }
        if self.no_human_readable {
            out.push(OsString::from("--no-human-readable"));
        }
        for &flag in &self.forwarded_flags {
            out.push(OsString::from(flag));
        }
        for (flag, val) in &self.forwarded_opts {
            push_opt(out, flag, val);
        }
    }
}

fn push_profile_or_config(
    out: &mut Vec<OsString>,
    profile_flag: &str,
    config_flag: &str,
    profile: Option<&OsStr>,
    config: Option<&OsStr>,
    default_profile: Option<&OsStr>,
) {
    if let Some(c) = config {
        push_opt(out, config_flag, c);
    } else if let Some(p) = profile.or(default_profile) {
        push_opt(out, profile_flag, p);
    }
}

fn set_flag(flags: &mut Vec<&'static str>, flag: &'static str) {
    if !flags.contains(&flag) {
        flags.push(flag);
    }
}

fn set_opt(opts: &mut Vec<(&'static str, OsString)>, flag: &'static str, val: OsString) {
    if let Some(entry) = opts.iter_mut().find(|(k, _)| *k == flag) {
        entry.1 = val;
    } else {
        opts.push((flag, val));
    }
}

fn check_host(flag: &str, host: &OsStr) -> Result<(), String> {
    let bytes = host.as_bytes();
    if bytes.is_empty() {
        return Err(format!("option '{flag}' requires a non-empty host"));
    }
    if bytes[0] == b'-' {
        return Err(format!(
            "invalid host '{}' for '{flag}'",
            String::from_utf8_lossy(bytes)
        ));
    }
    Ok(())
}

fn push_opt(out: &mut Vec<OsString>, flag: &str, val: &OsStr) {
    out.push(OsString::from(flag));
    out.push(val.to_os_string());
}

/// Split a command string like a POSIX shell splits words, without expansion
/// (matches `hashsync`'s `src/ssh.rs`).
pub fn shell_split(text: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    let mut words = Vec::new();
    let mut word: Option<Vec<u8>> = None;
    let mut bytes = text.iter().copied();
    while let Some(byte) = bytes.next() {
        match byte {
            b' ' | b'\t' | b'\n' => {
                if let Some(word) = word.take() {
                    words.push(word);
                }
            }
            b'\\' => match bytes.next() {
                None => return Err("trailing backslash".into()),
                Some(b'\n') => {}
                Some(quoted) => word.get_or_insert_default().push(quoted),
            },
            b'\'' => {
                let word = word.get_or_insert_default();
                loop {
                    match bytes.next() {
                        None => return Err("unterminated single quote".into()),
                        Some(b'\'') => break,
                        Some(byte) => word.push(byte),
                    }
                }
            }
            b'"' => {
                let word = word.get_or_insert_default();
                loop {
                    match bytes.next() {
                        None => return Err("unterminated double quote".into()),
                        Some(b'"') => break,
                        Some(b'\\') => match bytes.next() {
                            None => return Err("unterminated double quote".into()),
                            Some(b'\n') => {}
                            Some(quoted @ (b'$' | b'`' | b'"' | b'\\')) => word.push(quoted),
                            Some(other) => word.extend([b'\\', other]),
                        },
                        Some(byte) => word.push(byte),
                    }
                }
            }
            byte => word.get_or_insert_default().push(byte),
        }
    }
    if let Some(word) = word {
        words.push(word);
    }
    Ok(words)
}

/// Build `exec` with every argument POSIX single-quoted, escaping embedded `'`
/// as `'\''` and preserving all other bytes, including non-UTF-8 bytes.
pub fn remote_command(argv: &[&[u8]]) -> Vec<u8> {
    let mut out = b"exec".to_vec();
    for arg in argv {
        out.extend_from_slice(b" '");
        for &byte in *arg {
            match byte {
                b'\'' => out.extend_from_slice(b"'\\''"),
                byte => out.push(byte),
            }
        }
        out.push(b'\'');
    }
    out
}

/// Format a byte count identically to `hashsync`'s `units::Bytes`.
pub fn format_bytes(count: u64, human_readable: bool) -> String {
    const UNITS: [&str; 5] = ["KiB", "MiB", "GiB", "TiB", "PiB"];
    if count < 1024 || !human_readable {
        return format!("{count} B");
    }
    let mut unit = 0;
    loop {
        let divisor = 1u128 << (10 * (unit + 1));
        let hundredths = (u128::from(count) * 100 + divisor / 2) / divisor;
        if hundredths < 1024 * 100 || unit == UNITS.len() - 1 {
            return format!(
                "{}.{:02} {}",
                hundredths / 100,
                hundredths % 100,
                UNITS[unit]
            );
        }
        unit += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(words: &[&str]) -> Result<Action, String> {
        Args::parse(words.iter().copied())
    }

    fn run_args(words: &[&str]) -> Args {
        match parse(words).unwrap() {
            Action::Run(args) => *args,
            other => panic!("expected Run, got {other:?}"),
        }
    }

    fn to_strings(argv: &[OsString]) -> Vec<String> {
        argv.iter()
            .map(|s| s.to_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn help_and_version() {
        assert_eq!(parse(&["--help"]), Ok(Action::Help));
        assert_eq!(parse(&["-h"]), Ok(Action::Help));
        assert_eq!(parse(&["--version"]), Ok(Action::Version));
        assert_eq!(parse(&["-V"]), Ok(Action::Version));
        assert!(parse(&["--help=1"]).is_err());
    }

    #[test]
    fn pull_defaults_and_profile_overrides() {
        let a = run_args(&["--from", "builder", "/nix/store/aaa-x"]);
        assert_eq!(
            to_strings(&a.metadata_ssh_argv(OsStr::new("builder"))),
            vec![
                "ssh",
                "-o",
                "ClearAllForwardings=yes",
                "-o",
                "RemoteCommand=none",
                "-T",
                "-x",
                "builder",
                "exec 'nix-store' '--serve'",
            ]
        );
        assert_eq!(
            to_strings(&a.hashsync_ssh_args(false, OsStr::new("builder"))),
            vec![
                "ssh",
                "--profile",
                "nix",
                "--no-shell",
                "--batch-stdin",
                "--batch-stdout",
                "--ssh",
                "ssh -o ControlPath=none",
                "--",
                "builder",
                "nix-store",
                "--serve",
            ]
        );

        // Overriding profile / config suppresses default `--profile nix`.
        let p = run_args(&["--from=builder", "--profile=custom", "/nix/store/aaa-x"]);
        let hs = to_strings(&p.hashsync_ssh_args(false, OsStr::new("builder")));
        assert!(hs.windows(2).any(|w| w == ["--profile", "custom"]));
        assert!(!hs.windows(2).any(|w| w == ["--profile", "nix"]));

        let c = run_args(&[
            "--from",
            "builder",
            "--config",
            "/etc/a.toml",
            "/nix/store/aaa-x",
        ]);
        let hs = to_strings(&c.hashsync_ssh_args(false, OsStr::new("builder")));
        assert!(hs.windows(2).any(|w| w == ["--config", "/etc/a.toml"]));
        assert!(!hs.iter().any(|s| s == "--profile"));
    }

    #[test]
    fn push_defaults_and_profile_overrides() {
        let a = run_args(&["--to", "server", "./result"]);
        assert_eq!(
            to_strings(&a.hashsync_ssh_args(true, OsStr::new("server"))),
            vec![
                "ssh",
                "--server-profile",
                "nix",
                "--dedup-stdin",
                "--no-shell",
                "--batch-stdin",
                "--batch-stdout",
                "--ssh",
                "ssh -o ControlPath=none",
                "--",
                "server",
                "nix-store",
                "--serve",
                "--write",
            ]
        );

        let c = run_args(&[
            "--to",
            "server",
            "--config",
            "/local.toml",
            "--server-config",
            "/remote.toml",
            "./result",
        ]);
        let hs = to_strings(&c.hashsync_ssh_args(true, OsStr::new("server")));
        assert!(hs.windows(2).any(|w| w == ["--config", "/local.toml"]));
        assert!(
            hs.windows(2)
                .any(|w| w == ["--server-config", "/remote.toml"])
        );
        assert!(!hs.iter().any(|s| s == "--server-profile"));
    }

    #[test]
    fn ssh_command_and_control_master_handling() {
        let a = run_args(&[
            "--from",
            "host",
            "--ssh",
            "ssh -p 2222 -i 'my key'",
            "-l",
            "alice",
            "/nix/store/x",
        ]);
        assert_eq!(
            to_strings(&a.metadata_ssh_argv(OsStr::new("host"))),
            vec![
                "ssh",
                "-o",
                "ClearAllForwardings=yes",
                "-o",
                "RemoteCommand=none",
                "-p",
                "2222",
                "-i",
                "my key",
                "-T",
                "-x",
                "-l",
                "alice",
                "host",
                "exec 'nix-store' '--serve'",
            ]
        );
        let hs = to_strings(&a.hashsync_ssh_args(false, OsStr::new("host")));
        assert!(
            hs.windows(2)
                .any(|w| w == ["--ssh", "ssh -p 2222 -i 'my key' -o ControlPath=none"])
        );
        assert!(hs.windows(2).any(|w| w == ["-l", "alice"]));

        // Appends `-o ControlPath=none` unconditionally; OpenSSH's
        // first-value-wins rule lets an explicit `-S` or `-o ControlPath` win.
        let a = run_args(&["--from", "host", "--ssh", "ssh -S /tmp/ctl", "/nix/store/x"]);
        let hs = to_strings(&a.hashsync_ssh_args(false, OsStr::new("host")));
        assert!(
            hs.windows(2)
                .any(|w| w == ["--ssh", "ssh -S /tmp/ctl -o ControlPath=none"])
        );
    }

    #[test]
    fn forwards_all_hashsync_options_and_host_to_host_quoting() {
        let a = run_args(&[
            "--from",
            "builder",
            "--to",
            "server",
            "--wait",
            "--scan-immutable",
            "--compact",
            "--no-compression-long",
            "--no-sender-cache",
            "--profile",
            "alt",
            "--hashsync-path",
            "bin/hashsync",
            "--lookahead",
            "64MiB",
            "--negative-cache",
            "32MiB",
            "--probe-threads",
            "4",
            "--compression-level",
            "3",
            "--compression-threads",
            "2",
            "--spool-limit",
            "1GiB",
            "-q",
            "--no-human-readable",
            "--",
            "/nix/store/it's a $path",
        ]);
        let argv =
            to_strings(&a.host_to_host_ssh_argv(OsStr::new("builder"), OsStr::new("server")));
        assert_eq!(
            &argv[..8],
            [
                "ssh",
                "-o",
                "ClearAllForwardings=yes",
                "-o",
                "RemoteCommand=none",
                "-A",
                "-T",
                "-x",
            ]
        );
        assert_eq!(argv[argv.len() - 2], "server");
        let cmd = argv.last().unwrap();
        assert_eq!(
            cmd,
            "exec 'hashsync-copy-closure' '--from' 'builder' '--profile' 'alt' '-q' \
             '--no-human-readable' '--wait' '--scan-immutable' '--compact' \
             '--no-compression-long' '--no-sender-cache' '--hashsync-path' 'bin/hashsync' \
             '--lookahead' '64MiB' '--negative-cache' '32MiB' '--probe-threads' '4' \
             '--compression-level' '3' '--compression-threads' '2' '--spool-limit' '1GiB' \
             '--' '/nix/store/it'\\''s a $path'"
        );
    }

    #[test]
    fn remote_command_preserves_non_utf8_bytes() {
        let raw = vec![
            OsString::from("--from"),
            OsString::from("src"),
            OsString::from("--to"),
            OsString::from("dst"),
            OsString::from_vec(b"/nix/store/bad-\xff'name".to_vec()),
        ];
        let Action::Run(a) = Args::parse(raw).unwrap() else {
            panic!("expected Run");
        };
        let argv = a.host_to_host_ssh_argv(OsStr::new("src"), OsStr::new("dst"));
        let cmd = argv.last().unwrap().as_bytes();
        assert_eq!(
            cmd,
            b"exec 'hashsync-copy-closure' '--from' 'src' '--' '/nix/store/bad-\xff'\\''name'"
        );
    }

    #[test]
    fn rejects_invalid_and_managed_options_and_conflicts() {
        for bad in [
            &[][..],
            &["/nix/store/x"],
            &["--from", "h"],
            &["--from", "", "/nix/store/x"],
            &["--from", "-h2", "/nix/store/x"],
            &["--from", "h", "--to", "h2", "-l", "u", "/nix/store/x"],
            &[
                "--from",
                "h",
                "--profile",
                "a",
                "--config",
                "/b",
                "/nix/store/x",
            ],
            &[
                "--to",
                "h",
                "--server-profile",
                "a",
                "--server-config",
                "/b",
                "/nix/store/x",
            ],
            &["--from", "h", "--no-update", "--compact", "/nix/store/x"],
            &[
                "--from",
                "h",
                "--no-update",
                "--scan-immutable",
                "/nix/store/x",
            ],
            &["--from", "h", "--dedup-stdin", "/nix/store/x"],
            &["--from", "h", "--dedup-stdout", "/nix/store/x"],
            &["--from", "h", "--no-shell", "/nix/store/x"],
            &["--from", "h", "-s", "/nix/store/x"],
            &["--from", "h", "-n", "/nix/store/x"],
            &["--from", "h", "--batch-stdin", "/nix/store/x"],
            &["--from", "h", "--batch-stdout", "/nix/store/x"],
            &["--from", "h", "--wait=1", "/nix/store/x"],
            &["--from", "h", "--unknown", "/nix/store/x"],
            &["--from", "h", "-z", "/nix/store/x"],
            &["--from", "h", "--ssh", "", "/nix/store/x"],
            &["--from", "h", "--ssh", "ssh 'unterminated", "/nix/store/x"],
        ] {
            assert!(parse(bad).is_err(), "expected error for {bad:?}");
        }
    }

    #[test]
    fn shell_split_matches_posix_rules() {
        assert_eq!(
            shell_split(b"ssh -p 22").unwrap(),
            vec![&b"ssh"[..], b"-p", b"22"]
        );
        assert_eq!(
            shell_split(b"ssh 'a b'").unwrap(),
            vec![&b"ssh"[..], b"a b"]
        );
        assert_eq!(shell_split(b"a\\\nb").unwrap(), vec![&b"ab"[..]]);
        assert_eq!(shell_split(br#""a\$\x""#).unwrap(), vec![&b"a$\\x"[..]]);
        assert!(shell_split(b"end\\").is_err());
        assert!(shell_split(b"'open").is_err());
        assert!(shell_split(b"\"open").is_err());
    }

    #[test]
    fn format_bytes_matches_hashsync_units() {
        for (n, hr, expected) in [
            (0, true, "0 B"),
            (1023, true, "1023 B"),
            (1024, true, "1.00 KiB"),
            (1152, true, "1.13 KiB"),
            (1_048_570, true, "1023.99 KiB"),
            (1_048_571, true, "1.00 MiB"),
            (65 << 20, true, "65.00 MiB"),
            (5 << 30, true, "5.00 GiB"),
            (65 << 20, false, "68157440 B"),
        ] {
            assert_eq!(format_bytes(n, hr), expected, "{n} hr={hr}");
        }
    }
}
