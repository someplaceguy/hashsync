// Copyright 2026 Ricardo Correia
// SPDX-License-Identifier: GPL-3.0-or-later

//! Nix `nix-store --serve` (ServeProto 2.5) wire codec, exact stream splicing,
//! and dependency topological sorting.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::{self, Read, Write};

pub const SERVE_MAGIC_1: u64 = 0x390c_9deb;
pub const SERVE_MAGIC_2: u64 = 0x5452_eecb;
pub const PROTO_VERSION: u64 = 0x0205;

const CMD_QUERY_VALID_PATHS: u64 = 1;
const CMD_QUERY_PATH_INFOS: u64 = 2;
const CMD_DUMP_STORE_PATH: u64 = 3;
const CMD_QUERY_CLOSURE: u64 = 7;
const CMD_ADD_TO_STORE_NAR: u64 = 9;

const SPLICE_BUF_SIZE: usize = 64 * 1024;

/// Metadata for one store path returned by `QueryPathInfos` and sent in
/// `AddToStoreNar`. `nar_size` is guaranteed non-zero.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathInfo {
    pub path: Vec<u8>,
    pub deriver: Vec<u8>,
    pub refs: Vec<Vec<u8>>,
    pub nar_size: u64,
    pub nar_hash: Vec<u8>,
    pub ca: Vec<u8>,
    pub sigs: Vec<Vec<u8>>,
}

/// Failure during exact-length byte splicing, distinguishing which side failed
/// so the caller can attribute a broken pipe or early EOF to the right child.
#[derive(Debug)]
pub enum SpliceError {
    Read(io::Error),
    Write(io::Error),
    UnexpectedEof { expected: u64, copied: u64 },
}

impl fmt::Display for SpliceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SpliceError::Read(e) => write!(f, "reading NAR stream: {e}"),
            SpliceError::Write(e) => write!(f, "writing NAR stream: {e}"),
            SpliceError::UnexpectedEof { expected, copied } => write!(
                f,
                "unexpected EOF in NAR stream after {copied} of {expected} bytes"
            ),
        }
    }
}

pub fn write_u64(w: &mut impl Write, v: u64) -> io::Result<()> {
    w.write_all(&v.to_le_bytes())
}

pub fn read_u64(r: &mut impl Read) -> io::Result<u64> {
    let mut buf = [0u8; 8];
    r.read_exact(&mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

pub fn write_bytes(w: &mut impl Write, data: &[u8]) -> io::Result<()> {
    write_u64(w, data.len() as u64)?;
    w.write_all(data)?;
    let rem = data.len() % 8;
    if rem != 0 {
        w.write_all(&[0u8; 8][..8 - rem])?;
    }
    Ok(())
}

pub fn read_bytes(r: &mut impl Read) -> io::Result<Vec<u8>> {
    let len = read_u64(r)?;
    let mut buf = Vec::with_capacity(len.min(4096) as usize);
    r.by_ref().take(len).read_to_end(&mut buf)?;
    if (buf.len() as u64) != len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "unexpected EOF reading serve protocol string",
        ));
    }
    let rem = (len % 8) as usize;
    if rem != 0 {
        let mut pad = [0u8; 8];
        let pad_len = 8 - rem;
        r.read_exact(&mut pad[..pad_len])?;
        if pad[..pad_len].iter().any(|&b| b != 0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "non-zero padding in serve protocol string",
            ));
        }
    }
    Ok(buf)
}

pub fn write_bytes_list(w: &mut impl Write, items: &[Vec<u8>]) -> io::Result<()> {
    write_u64(w, items.len() as u64)?;
    for item in items {
        write_bytes(w, item)?;
    }
    Ok(())
}

pub fn read_bytes_list(r: &mut impl Read) -> io::Result<Vec<Vec<u8>>> {
    let count = read_u64(r)?;
    let mut items = Vec::with_capacity(count.min(1024) as usize);
    for _ in 0..count {
        items.push(read_bytes(r)?);
    }
    Ok(items)
}

pub fn write_handshake(w: &mut impl Write) -> io::Result<()> {
    write_u64(w, SERVE_MAGIC_1)?;
    write_u64(w, PROTO_VERSION)
}

pub fn read_greeting(r: &mut impl Read, peer: &str) -> Result<u64, String> {
    let magic = read_u64(r).map_err(|e| format!("reading greeting from {peer}: {e}"))?;
    if magic != SERVE_MAGIC_2 {
        return Err(format!(
            "'nix-store --serve' protocol mismatch from {peer} (got magic 0x{magic:08x})"
        ));
    }
    let version = read_u64(r).map_err(|e| format!("reading version from {peer}: {e}"))?;
    let major = version >> 8;
    let minor = version & 0xff;
    if major != 2 || minor < 5 {
        return Err(format!(
            "unsupported 'nix-store --serve' protocol version {major}.{minor} on {peer} (need >= 2.5)"
        ));
    }
    Ok(version)
}

pub fn write_query_closure(w: &mut impl Write, paths: &[Vec<u8>]) -> io::Result<()> {
    write_u64(w, CMD_QUERY_CLOSURE)?;
    write_u64(w, 0)?; // includeOutputs = false
    write_bytes_list(w, paths)
}

pub fn write_query_valid_paths(w: &mut impl Write, paths: &[Vec<u8>]) -> io::Result<()> {
    write_u64(w, CMD_QUERY_VALID_PATHS)?;
    write_u64(w, 0)?; // lock = false
    write_u64(w, 0)?; // substitute = false
    write_bytes_list(w, paths)
}

pub fn write_query_path_infos(w: &mut impl Write, paths: &[Vec<u8>]) -> io::Result<()> {
    write_u64(w, CMD_QUERY_PATH_INFOS)?;
    write_bytes_list(w, paths)
}

/// Read the `QueryPathInfos` response (terminated by an empty path) and verify
/// that every path in `expected` is returned once with a non-zero `nar_size`.
pub fn read_path_infos(r: &mut impl Read, expected: &[Vec<u8>]) -> Result<Vec<PathInfo>, String> {
    let expected_set: HashSet<&[u8]> = expected.iter().map(Vec::as_slice).collect();
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(expected_set.len());
    let mut infos = Vec::with_capacity(expected_set.len());

    loop {
        let path = read_bytes(r).map_err(|e| format!("reading QueryPathInfos path: {e}"))?;
        if path.is_empty() {
            break;
        }
        let deriver = read_bytes(r).map_err(|e| format!("reading deriver: {e}"))?;
        let refs = read_bytes_list(r).map_err(|e| format!("reading references: {e}"))?;
        let _download_size = read_u64(r).map_err(|e| format!("reading download size: {e}"))?;
        let nar_size = read_u64(r).map_err(|e| format!("reading NAR size: {e}"))?;
        // ServeProto >= 2.4 sends narHash, ca, then sigs.
        let nar_hash = read_bytes(r).map_err(|e| format!("reading NAR hash: {e}"))?;
        let ca = read_bytes(r).map_err(|e| format!("reading CA field: {e}"))?;
        let sigs = read_bytes_list(r).map_err(|e| format!("reading signatures: {e}"))?;

        if !expected_set.contains(path.as_slice()) {
            return Err(format!(
                "QueryPathInfos returned unexpected path '{}'",
                String::from_utf8_lossy(&path)
            ));
        }
        if !seen.insert(path.clone()) {
            return Err(format!(
                "QueryPathInfos returned duplicate path '{}'",
                String::from_utf8_lossy(&path)
            ));
        }
        if nar_size == 0 {
            return Err(format!(
                "missing or zero NAR size for '{}'",
                String::from_utf8_lossy(&path)
            ));
        }

        infos.push(PathInfo {
            path,
            deriver,
            refs,
            nar_size,
            nar_hash,
            ca,
            sigs,
        });
    }

    if seen.len() != expected_set.len() {
        for path in expected {
            if !seen.contains(path.as_slice()) {
                return Err(format!(
                    "source store is missing path info for '{}'",
                    String::from_utf8_lossy(path)
                ));
            }
        }
    }

    Ok(infos)
}

pub fn write_dump_store_path(w: &mut impl Write, path: &[u8]) -> io::Result<()> {
    write_u64(w, CMD_DUMP_STORE_PATH)?;
    write_bytes(w, path)
}

/// Write the `AddToStoreNar` command header; the caller must immediately write
/// `info.nar_size` raw NAR bytes afterwards. Note that `AddToStoreNar` orders
/// `sigs` before `ca` (the opposite of `QueryPathInfos`), and `nix-store
/// --serve --write` parses `nar_hash` via `Hash::parseAny`, which accepts the
/// `sha256:<nix32>` form from `QueryPathInfos` verbatim.
pub fn write_add_to_store_nar(w: &mut impl Write, info: &PathInfo) -> io::Result<()> {
    write_u64(w, CMD_ADD_TO_STORE_NAR)?;
    write_bytes(w, &info.path)?;
    write_bytes(w, &info.deriver)?;
    write_bytes(w, &info.nar_hash)?;
    write_bytes_list(w, &info.refs)?;
    write_u64(w, 0)?; // registrationTime
    write_u64(w, info.nar_size)?;
    write_u64(w, 0)?; // ultimate
    write_bytes_list(w, &info.sigs)?;
    write_bytes(w, &info.ca)
}

pub fn read_import_replies(r: &mut impl Read, count: usize) -> Result<(), String> {
    for i in 0..count {
        let reply =
            read_u64(r).map_err(|e| format!("reading import reply {}/{count}: {e}", i + 1))?;
        if reply != 1 {
            return Err(format!(
                "unexpected import reply {reply} for path {}/{count}",
                i + 1
            ));
        }
    }
    Ok(())
}

pub fn expect_eof(r: &mut impl Read, stream: &str) -> Result<(), String> {
    let mut byte = [0u8; 1];
    loop {
        match r.read(&mut byte) {
            Ok(0) => return Ok(()),
            Ok(_) => return Err(format!("unexpected trailing bytes on {stream}")),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(format!("reading EOF on {stream}: {e}")),
        }
    }
}

pub fn splice_exact(r: &mut impl Read, w: &mut impl Write, len: u64) -> Result<(), SpliceError> {
    let mut buf = [0u8; SPLICE_BUF_SIZE];
    let mut remaining = len;
    while remaining > 0 {
        let want = remaining.min(buf.len() as u64) as usize;
        let n = match r.read(&mut buf[..want]) {
            Ok(0) => {
                return Err(SpliceError::UnexpectedEof {
                    expected: len,
                    copied: len - remaining,
                });
            }
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(SpliceError::Read(e)),
        };
        w.write_all(&buf[..n]).map_err(SpliceError::Write)?;
        remaining -= n as u64;
    }
    Ok(())
}

/// Sort `infos` so every dependency appears before any path that references it.
/// External references (paths already valid on the destination) and self-references
/// (`r == p`) are ignored. Iterative 3-color DFS avoids stack overflow on deep
/// graphs and reports non-self reference cycles cleanly.
pub fn topo_sort(mut infos: Vec<PathInfo>) -> Result<Vec<PathInfo>, String> {
    infos.sort_by(|a, b| a.path.cmp(&b.path));
    let n = infos.len();
    let index: HashMap<&[u8], usize> = infos
        .iter()
        .enumerate()
        .map(|(i, info)| (info.path.as_slice(), i))
        .collect();

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mark {
        Unvisited,
        Visiting,
        Visited,
    }

    let mut marks = vec![Mark::Unvisited; n];
    let mut order = Vec::with_capacity(n);
    let mut stack: Vec<(usize, usize)> = Vec::new();

    for start in 0..n {
        if marks[start] == Mark::Visited {
            continue;
        }
        marks[start] = Mark::Visiting;
        stack.push((start, 0));
        while let Some(&mut (node, ref mut next_ref)) = stack.last_mut() {
            let refs = &infos[node].refs;
            if *next_ref < refs.len() {
                let dep_path = refs[*next_ref].as_slice();
                *next_ref += 1;
                let Some(&dep) = index.get(dep_path) else {
                    continue;
                };
                if dep == node {
                    continue;
                }
                match marks[dep] {
                    Mark::Visited => {}
                    Mark::Visiting => {
                        return Err(format!(
                            "reference cycle between '{}' and '{}'",
                            String::from_utf8_lossy(&infos[node].path),
                            String::from_utf8_lossy(&infos[dep].path),
                        ));
                    }
                    Mark::Unvisited => {
                        marks[dep] = Mark::Visiting;
                        stack.push((dep, 0));
                    }
                }
            } else {
                marks[node] = Mark::Visited;
                order.push(node);
                stack.pop();
            }
        }
    }

    let mut slots: Vec<Option<PathInfo>> = infos.into_iter().map(Some).collect();
    let sorted = order
        .into_iter()
        .map(|i| slots[i].take().expect("each index visited once"))
        .collect();
    Ok(sorted)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn bytes_and_padding_round_trip() {
        for len in [0usize, 1, 2, 7, 8, 9, 15, 16, 17] {
            let payload: Vec<u8> = (0..len).map(|i| (i * 37 + 0x80) as u8).collect();
            let mut buf = Vec::new();
            write_bytes(&mut buf, &payload).unwrap();
            assert_eq!(buf.len() % 8, 0);
            assert_eq!(buf.len(), 8 + payload.len().div_ceil(8) * 8);
            let mut cursor = Cursor::new(&buf);
            assert_eq!(read_bytes(&mut cursor).unwrap(), payload);
            assert_eq!(cursor.position() as usize, buf.len());
        }
    }

    #[test]
    fn rejects_nonzero_padding_and_truncated_huge_lengths() {
        let mut buf = Vec::new();
        write_bytes(&mut buf, b"abc").unwrap();
        *buf.last_mut().unwrap() = 1;
        assert!(read_bytes(&mut Cursor::new(&buf)).is_err());

        // Huge length/count on a truncated stream fails with EOF without
        // attempting to allocate the full claimed size.
        let mut trunc_str = Vec::new();
        write_u64(&mut trunc_str, u64::MAX).unwrap();
        assert_eq!(
            read_bytes(&mut Cursor::new(&trunc_str)).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        let mut trunc_list = Vec::new();
        write_u64(&mut trunc_list, u64::MAX).unwrap();
        assert_eq!(
            read_bytes_list(&mut Cursor::new(&trunc_list))
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn handshake_and_greeting_version_checks() {
        let mut req = Vec::new();
        write_handshake(&mut req).unwrap();
        let mut r = Cursor::new(&req);
        assert_eq!(read_u64(&mut r).unwrap(), SERVE_MAGIC_1);
        assert_eq!(read_u64(&mut r).unwrap(), 0x0205);

        for good in [0x0205u64, 0x0206, 0x0207, 0x02ff] {
            let mut resp = Vec::new();
            write_u64(&mut resp, SERVE_MAGIC_2).unwrap();
            write_u64(&mut resp, good).unwrap();
            assert_eq!(
                read_greeting(&mut Cursor::new(&resp), "peer").unwrap(),
                good
            );
        }

        for bad_ver in [0x0204u64, 0x0200, 0x0105, 0x0305, 0x01_0205] {
            let mut resp = Vec::new();
            write_u64(&mut resp, SERVE_MAGIC_2).unwrap();
            write_u64(&mut resp, bad_ver).unwrap();
            assert!(read_greeting(&mut Cursor::new(&resp), "peer").is_err());
        }

        let mut bad_magic = Vec::new();
        write_u64(&mut bad_magic, 0xdead_beef).unwrap();
        write_u64(&mut bad_magic, 0x0205).unwrap();
        assert!(read_greeting(&mut Cursor::new(&bad_magic), "peer").is_err());
    }

    #[test]
    fn query_path_infos_and_add_to_store_nar_wire_format() {
        let path = b"/nix/store/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-foo".to_vec();
        let deriver = b"/nix/store/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-foo.drv".to_vec();
        let refs = vec![path.clone()];
        let nar_hash = b"sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73".to_vec();
        let ca = b"fixed:r:sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73".to_vec();
        let sigs = vec![b"cache.example.org-1:AAAA==".to_vec()];

        // Encode a QueryPathInfos response (`narHash`, `ca`, `sigs`).
        let mut resp = Vec::new();
        write_bytes(&mut resp, &path).unwrap();
        write_bytes(&mut resp, &deriver).unwrap();
        write_bytes_list(&mut resp, &refs).unwrap();
        write_u64(&mut resp, 999).unwrap(); // downloadSize (ignored)
        write_u64(&mut resp, 128).unwrap(); // narSize
        write_bytes(&mut resp, &nar_hash).unwrap();
        write_bytes(&mut resp, &ca).unwrap();
        write_bytes_list(&mut resp, &sigs).unwrap();
        write_bytes(&mut resp, b"").unwrap(); // sentinel

        let infos = read_path_infos(&mut Cursor::new(&resp), std::slice::from_ref(&path)).unwrap();
        assert_eq!(infos.len(), 1);
        let info = &infos[0];
        assert_eq!(info.path, path);
        assert_eq!(info.deriver, deriver);
        assert_eq!(info.refs, refs);
        assert_eq!(info.nar_size, 128);
        assert_eq!(info.nar_hash, nar_hash);
        assert_eq!(info.ca, ca);
        assert_eq!(info.sigs, sigs);

        // Encode AddToStoreNar and check exact wire field order (`sigs` BEFORE `ca`,
        // `narHash` passed through verbatim).
        let mut wire = Vec::new();
        write_add_to_store_nar(&mut wire, info).unwrap();
        let mut r = Cursor::new(&wire);
        assert_eq!(read_u64(&mut r).unwrap(), CMD_ADD_TO_STORE_NAR);
        assert_eq!(read_bytes(&mut r).unwrap(), path);
        assert_eq!(read_bytes(&mut r).unwrap(), deriver);
        assert_eq!(read_bytes(&mut r).unwrap(), nar_hash);
        assert_eq!(read_bytes_list(&mut r).unwrap(), refs);
        assert_eq!(read_u64(&mut r).unwrap(), 0); // regTime
        assert_eq!(read_u64(&mut r).unwrap(), 128); // narSize
        assert_eq!(read_u64(&mut r).unwrap(), 0); // ultimate
        assert_eq!(read_bytes_list(&mut r).unwrap(), sigs);
        assert_eq!(read_bytes(&mut r).unwrap(), ca);
        assert_eq!(r.position() as usize, wire.len());
    }

    #[test]
    fn read_path_infos_validates_completeness_and_nar_size() {
        let p1 = b"/nix/store/p1".to_vec();
        let p2 = b"/nix/store/p2".to_vec();
        let hash = b"sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73";

        let encode_one = |buf: &mut Vec<u8>, p: &[u8], nar_size: u64| {
            write_bytes(buf, p).unwrap();
            write_bytes(buf, b"").unwrap();
            write_bytes_list(buf, &[]).unwrap();
            write_u64(buf, nar_size).unwrap();
            write_u64(buf, nar_size).unwrap();
            write_bytes(buf, hash).unwrap();
            write_bytes(buf, b"").unwrap();
            write_bytes_list(buf, &[]).unwrap();
        };

        // Missing p2.
        let mut missing = Vec::new();
        encode_one(&mut missing, &p1, 64);
        write_bytes(&mut missing, b"").unwrap();
        assert!(read_path_infos(&mut Cursor::new(&missing), &[p1.clone(), p2.clone()]).is_err());

        // Zero nar_size.
        let mut zero = Vec::new();
        encode_one(&mut zero, &p1, 0);
        write_bytes(&mut zero, b"").unwrap();
        assert!(read_path_infos(&mut Cursor::new(&zero), std::slice::from_ref(&p1)).is_err());

        // Duplicate path.
        let mut dup = Vec::new();
        encode_one(&mut dup, &p1, 64);
        encode_one(&mut dup, &p1, 64);
        write_bytes(&mut dup, b"").unwrap();
        assert!(read_path_infos(&mut Cursor::new(&dup), std::slice::from_ref(&p1)).is_err());

        // Unexpected path.
        let mut extra = Vec::new();
        encode_one(&mut extra, &p1, 64);
        encode_one(&mut extra, &p2, 64);
        write_bytes(&mut extra, b"").unwrap();
        assert!(read_path_infos(&mut Cursor::new(&extra), std::slice::from_ref(&p1)).is_err());
    }

    fn make_info(name: &str, refs: &[&str]) -> PathInfo {
        PathInfo {
            path: name.as_bytes().to_vec(),
            deriver: Vec::new(),
            refs: refs.iter().map(|s| s.as_bytes().to_vec()).collect(),
            nar_size: 16,
            nar_hash: b"sha256:0000000000000000000000000000000000000000000000000000".to_vec(),
            ca: Vec::new(),
            sigs: Vec::new(),
        }
    }

    #[test]
    fn topo_sort_orders_dependencies_first_and_ignores_self_and_external_refs() {
        let infos = vec![
            make_info("app", &["app", "libA", "libB", "already-present"]),
            make_info("libA", &["base", "libA"]),
            make_info("libB", &["base"]),
            make_info("base", &["base", "already-present"]),
        ];
        let sorted = topo_sort(infos).unwrap();
        let pos = |name: &str| {
            sorted
                .iter()
                .position(|i| i.path == name.as_bytes())
                .unwrap()
        };
        assert_eq!(sorted.len(), 4);
        assert!(pos("base") < pos("libA"));
        assert!(pos("base") < pos("libB"));
        assert!(pos("libA") < pos("app"));
        assert!(pos("libB") < pos("app"));
    }

    #[test]
    fn topo_sort_detects_cycles_and_handles_deep_chains() {
        let cycle2 = vec![make_info("a", &["b"]), make_info("b", &["a"])];
        let err = topo_sort(cycle2).unwrap_err();
        assert!(err.contains("cycle"), "{err}");

        let cycle3 = vec![
            make_info("a", &["b"]),
            make_info("b", &["c"]),
            make_info("c", &["a"]),
        ];
        assert!(topo_sort(cycle3).is_err());

        // Deep chain (2000 nodes) must not overflow the stack.
        let mut chain = Vec::with_capacity(2000);
        for i in 0..2000 {
            let name = format!("p{i:04}");
            let refs = if i == 0 {
                Vec::new()
            } else {
                vec![format!("p{:04}", i - 1).into_bytes()]
            };
            chain.push(PathInfo {
                path: name.into_bytes(),
                deriver: Vec::new(),
                refs,
                nar_size: 16,
                nar_hash: b"sha256:0000000000000000000000000000000000000000000000000000".to_vec(),
                ca: Vec::new(),
                sigs: Vec::new(),
            });
        }
        let sorted = topo_sort(chain).unwrap();
        assert_eq!(sorted.len(), 2000);
        assert_eq!(sorted[0].path, b"p0000");
        assert_eq!(sorted[1999].path, b"p1999");
    }

    #[test]
    fn splice_exact_and_eof_and_replies() {
        let data: Vec<u8> = (0..(200 * 1024 + 13)).map(|i| (i % 251) as u8).collect();
        let mut src = Cursor::new(&data);
        let mut dst = Vec::new();
        splice_exact(&mut src, &mut dst, 200 * 1024).unwrap();
        assert_eq!(dst.as_slice(), &data[..200 * 1024]);
        // 13 trailing bytes remain.
        assert!(expect_eof(&mut src, "test").is_err());

        // Short read returns UnexpectedEof.
        let mut short = Cursor::new(&data[..100]);
        let mut dst2 = Vec::new();
        assert!(matches!(
            splice_exact(&mut short, &mut dst2, 200),
            Err(SpliceError::UnexpectedEof {
                expected: 200,
                copied: 100
            })
        ));

        // Import replies: all 1s pass, non-1 fails.
        let mut replies = Vec::new();
        write_u64(&mut replies, 1).unwrap();
        write_u64(&mut replies, 1).unwrap();
        let mut r = Cursor::new(&replies);
        read_import_replies(&mut r, 2).unwrap();
        expect_eof(&mut r, "replies").unwrap();

        let mut bad = Vec::new();
        write_u64(&mut bad, 1).unwrap();
        write_u64(&mut bad, 0).unwrap();
        assert!(read_import_replies(&mut Cursor::new(&bad), 2).is_err());
    }
}
