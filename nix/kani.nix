{
  pkgs,
  fenix,
  system,
  compilerTools,
}:
let
  version = "0.68.0";
  # Must match `rust-toolchain.toml` in upstream `model-checking/kani` at tag `kani-${version}`.
  toolchainDate = "2026-08-21";
  toolchainSha256 = "sha256-PDDMZVp1SdCzABXNAy+Unocj2lrQOfZy0EUgu66k520=";

  targets = {
    aarch64-darwin = {
      target = "aarch64-apple-darwin";
      hash = "sha256-pdOaXV50glOlU6pi8pXGw5coeSeijl4yaR1/8u2gw5g=";
    };
    x86_64-darwin = {
      target = "x86_64-apple-darwin";
      hash = "sha256-sTZ/aUwTUKvK4TNwH3izvj/W6b62ZoGiLqC8rAzDSAg=";
    };
    x86_64-linux = {
      target = "x86_64-unknown-linux-gnu";
      hash = "sha256-MuK0hNc+3gu/ZKLPCHnEJZQiSX2K7E7mfUSN6a54Q9M=";
    };
    aarch64-linux = {
      target = "aarch64-unknown-linux-gnu";
      hash = "sha256-AELSaIvxVQJw3vSnnJaq7qE4YxgYy0q1SAEg8tUalCw=";
    };
  };

  platform = targets.${system} or (throw "Unsupported system for Kani ${version}: ${system}");

  kaniToolchain =
    (
      (fenix.packages.${system}.toolchainOf {
        channel = "nightly";
        date = toolchainDate;
        sha256 = toolchainSha256;
      }).withComponents
      [
        "cargo"
        "rustc"
        "rust-src"
        "rust-std"
        "llvm-tools-preview"
      ]
    ).overrideAttrs
      (previous: {
        # Fenix patches compiler-library paths with this tool on macOS.
        nativeBuildInputs = (previous.nativeBuildInputs or [ ]) ++ compilerTools;
      });

  kani = pkgs.stdenv.mkDerivation {
    pname = "kani-verifier";
    inherit version;

    src = pkgs.fetchurl {
      url = "https://github.com/model-checking/kani/releases/download/kani-${version}/kani-${version}-${platform.target}.tar.gz";
      hash = platform.hash;
    };

    strictDeps = true;
    dontConfigure = true;
    dontBuild = true;
    # Preserve prebuilt Mach-O signatures on macOS and compiler symbols on Linux.
    dontStrip = true;

    nativeBuildInputs = [
      pkgs.makeWrapper
    ]
    ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [ pkgs.autoPatchelfHook ];

    buildInputs = pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [
      pkgs.stdenv.cc.cc.lib
      kaniToolchain
    ];

    installPhase = ''
      runHook preInstall
      mkdir -p "$out"
      cp -a . "$out/"
      ln -s "${kaniToolchain}" "$out/toolchain"

      makeWrapper "$out/bin/kani-driver" "$out/bin/cargo-kani" \
        --argv0 cargo-kani \
        --unset RUSTUP_TOOLCHAIN \
        --prefix PATH : "$out/bin:$out/toolchain/bin"

      makeWrapper "$out/bin/kani-driver" "$out/bin/kani" \
        --argv0 kani \
        --unset RUSTUP_TOOLCHAIN \
        --prefix PATH : "$out/bin:$out/toolchain/bin"
      runHook postInstall
    '';

    doInstallCheck = true;
    installCheckPhase = ''
      runHook preInstallCheck
      expected_rustc="$(tr -d '\r\n' < "$out/rustc-version")"
      actual_rustc="$("$out/toolchain/bin/rustc" --version | tr -d '\r\n')"
      if [ "$actual_rustc" != "$expected_rustc" ]; then
        echo "error: Kani toolchain rustc mismatch: expected '$expected_rustc', got '$actual_rustc'" >&2
        exit 1
      fi

      "$out/bin/kani-compiler" --version

      cargo_kani_version="$("$out/bin/cargo-kani" --version 2>&1)"
      printf '%s\n' "$cargo_kani_version"
      printf '%s\n' "$cargo_kani_version" | grep -F "Kani Rust Verifier ${version} (cargo plugin)" >/dev/null
      printf '%s\n' "$cargo_kani_version" | grep -F "CBMC " >/dev/null
      if printf '%s\n' "$cargo_kani_version" | grep -Fi "warning:" >/dev/null; then
        echo "error: unexpected warning from cargo-kani --version" >&2
        exit 1
      fi

      kani_version="$("$out/bin/kani" --version 2>&1)"
      printf '%s\n' "$kani_version"
      printf '%s\n' "$kani_version" | grep -F "Kani Rust Verifier ${version} (standalone)" >/dev/null
      printf '%s\n' "$kani_version" | grep -F "CBMC " >/dev/null
      if printf '%s\n' "$kani_version" | grep -Fi "warning:" >/dev/null; then
        echo "error: unexpected warning from kani --version" >&2
        exit 1
      fi

      "$out/bin/cbmc" --version
      "$out/bin/kissat" --version
      runHook postInstallCheck
    '';

    meta = {
      description = "Kani Rust Verifier pinned release bundle with CBMC and matching nightly toolchain";
      homepage = "https://model-checking.github.io/kani/";
      license = with pkgs.lib.licenses; [
        asl20
        mit
      ];
      platforms = builtins.attrNames targets;
    };
  };
in
{
  inherit kani kaniToolchain;
}
