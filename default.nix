# Copyright 2026 Ricardo Correia
# SPDX-License-Identifier: GPL-3.0-or-later
#
# The hashsync package (DESIGN.md §11):
#
#     nix-build
#
# `pkgs` selects the platform. A cross build, here for 64-bit ARM:
#
#     nix-build --arg pkgs 'import <nixpkgs> { crossSystem = "aarch64-linux"; }'
#
# A static build, linked with musl, which runs on any Linux system of its
# architecture, such as a server without Nix, where `hashsync ssh
# --hashsync-path` names it:
#
#     nix-build --arg pkgs '(import <nixpkgs> {}).pkgsStatic'
#
# `shell.sh` enters the development shell of this expression.
{
  pkgs ? import <nixpkgs> {},
  shell ? false,
  # The Cargo feature `mimalloc`: allocate through mimalloc. The argument
  # isn't called `mimalloc`, since `callPackage` would then pass the nixpkgs
  # package of that name.
  withMimalloc ? true,
}:

with pkgs;

let
  cargoToml = lib.importTOML ./Cargo.toml;

  # Cargo's default features, without `mimalloc` when `withMimalloc` is
  # false.
  features =
    if withMimalloc then
      cargoToml.features.default
    else
      lib.remove "mimalloc" cargoToml.features.default;

  # A development shell needs no source; a build takes the checkout without
  # ignored files and version-control directories.
  src =
    if shell then
      builtins.filterSource (path: type: false) ./.
    else
      nix-gitignore.gitignoreSourcePure [ "/.git/\n/.jj/\n" ./.gitignore ] ./.;

  # The tests and the install check run the binary, which a cross build
  # cannot do.
  canRun = stdenv.buildPlatform.canExecute stdenv.hostPlatform;

  # The CPU that rustc compiles for, from the `gcc.arch` of the platform,
  # when that isn't the default of its architecture. GCC then compiles the
  # C and C++ code for it too: the `cc` crate passes `-march=x86-64`, which
  # would override the `-march` of the compiler wrapper, unless rustc has
  # a `-C target-cpu`. Without SSE 4.2, RocksDB computes its CRC32C
  # checksums in software. These `-march` names are the same for rustc.
  gccArch = stdenv.hostPlatform.gcc.arch or null;
  defaultGccArch = (lib.systems.elaborate stdenv.hostPlatform.config).gcc.arch or null;
  rustCpus = [
    "x86-64-v2"
    "x86-64-v3"
    "x86-64-v4"
    "znver1"
    "znver2"
    "znver3"
    "znver4"
    "znver5"
  ];
  targetCpu =
    if gccArch == defaultGccArch then
      null
    else if lib.elem gccArch rustCpus then
      gccArch
    else
      throw "hashsync: no rustc CPU for gcc.arch \"${gccArch}\"; add it to rustCpus in default.nix";

  # Cargo adds the flags of this variable to those that the Cargo
  # configuration of nixpkgs gives the target, such as
  # -Cforce-frame-pointers=yes; RUSTFLAGS would replace them.
  #
  # Rust links a static binary for musl as a static PIE, but nixpkgs builds
  # the static libraries of a static build without -fPIE, and the link then
  # fails on those of libstdc++. So a static binary is not position
  # independent.
  targetRustflags =
    lib.optional stdenv.hostPlatform.isStatic "-C relocation-model=static"
    ++ lib.optional (targetCpu != null) "-C target-cpu=${targetCpu}";
in

rustPlatform.buildRustPackage {
  pname = cargoToml.package.name;
  version = cargoToml.workspace.package.version;

  inherit src;

  # Dependencies come from the committed lockfile; no separate hash. With
  # `--locked`, a lockfile that no longer matches Cargo.toml fails the
  # build instead of being updated in it.
  cargoLock.lockFile = ./Cargo.lock;
  cargoBuildFlags = [ "--locked" ];
  cargoTestFlags = [ "--locked" ];

  buildNoDefaultFeatures = true;
  buildFeatures = map (f: "hashsync/${f}") features;

  env = lib.optionalAttrs (targetRustflags != [ ]) {
    "CARGO_TARGET_${stdenv.hostPlatform.rust.cargoEnvVarTarget}_RUSTFLAGS" =
      lib.concatStringsSep " " targetRustflags;
  };

  # RocksDB and, with the `mimalloc` feature, `src/cxx_allocation.cc` are
  # C++; LZ4, libzstd, and BLAKE3's SIMD code are C. The build scripts
  # compile them with the target compilers that rustPlatform provides.
  # bindgen generates RocksDB's bindings through libclang.
  #
  # Keep the bundled C libraries (DESIGN.md §9): nixpkgs's cargoSetupHook
  # otherwise exports ZSTD_SYS_USE_PKG_CONFIG=1, overriding zstd-sys's
  # `vendored` feature, even though the `mimalloc` feature calls zstd's
  # ZSTD_STATIC_LINKING_ONLY allocator API (`ZSTD_create*Ctx_advanced`),
  # which upstream forbids dynamically linking.
  dontCargoUseSystemLibs = true;

  nativeBuildInputs = [
    installShellFiles
    rustPlatform.bindgenHook
  ]
  ++ lib.optionals shell [
    # `scripts/notices.sh` generates THIRD-PARTY-NOTICES with cargo-about,
    # and `scripts/release.sh` makes the release tarball with this git and
    # zstd, so that the tarball depends on nixpkgs rather than on the tools
    # of the host.
    cargo-about
    clippy
    git
    rustfmt
    zstd
  ];

  doCheck = canRun;

  # The transfer tests run rsync with `hashsync ssh` as its remote shell,
  # and a test of the man page converts it to AsciiDoc with pandoc. The
  # development shell gets both too, since it builds with checks.
  nativeCheckInputs = [
    pandoc
    rsync
  ];

  postInstall = ''
    installManPage docs/hashsync.1

    # The licenses of the bundled code require their notices to come with the
    # binary.
    install -Dm644 -t $out/share/doc/hashsync COPYING THIRD-PARTY-NOTICES
  '';

  # `install-check.sh` checks the binary as installed, after the fixup that
  # strips its debug information and shrinks its RPATH, and its man page,
  # which it lints with mandoc. The development shell gets mandoc too.
  doInstallCheck = canRun;
  nativeInstallCheckInputs = [ mandoc ];
  installCheckPhase = ''
    runHook preInstallCheck
    bash install-check.sh \
      ${lib.optionalString stdenv.hostPlatform.isStatic "--static"} \
      ${lib.optionalString withMimalloc "--mimalloc"} \
      "$out"
    runHook postInstallCheck
  '';

  meta = {
    description = "Run a command through SSH, deduplicating its stdout or its stdin against indexed blocks";
    license = lib.getLicenseFromSpdxId cargoToml.package.license;
    mainProgram = "hashsync";
    platforms = lib.platforms.linux;
  };
}
