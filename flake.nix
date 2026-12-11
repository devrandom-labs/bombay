{
  description = "bombay — typed local actor runtime composition";
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
    utils.url = "github:numtide/flake-utils";
    crane.url = "github:ipetkov/crane";
    fenix = {
      url = "github:nix-community/fenix";
      inputs = {
        nixpkgs.follows = "nixpkgs";
      };
    };
  };
  outputs =
    {
      self,
      nixpkgs,
      utils,
      crane,
      fenix,
      ...
    }:
    utils.lib.eachDefaultSystem (
      system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        compilerTools = pkgs.lib.optionals pkgs.stdenv.hostPlatform.isDarwin [ pkgs.darwin.cctools ];
        diagnostics = builtins.fromJSON (
          builtins.readFile ./crates/bombay/tests/compile/diagnostics/compilers.json
        );
        diagnosticCargoArgs = "-p bombay-rs -p bombay-engine -p observe-tests --features axum";
        # Mnesis (`durable`) targets Rust 1.99+; the 1.96 MSRV gate checks every 1.96-compatible feature.
        minimumRemoteCargoArgs = "-p bombay-rs --features remote,axum,conformance";
        minimumRust = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).workspace.package.rust-version;

        # Nix and rustup resolve the same pinned toolchain declaration.
        toolchain =
          (fenix.packages.${system}.fromToolchainFile {
            file = ./rust-toolchain.toml;
            sha256 = "sha256-zm3dyIY2T414ZRR3EhLOvptzG6gta4WZUcawzMUWtqI=";
          }).overrideAttrs
            (previous: {
              # Fenix patches compiler-library paths with this tool on macOS.
              nativeBuildInputs = (previous.nativeBuildInputs or [ ]) ++ compilerTools;
            });
        craneLib = (crane.mkLib pkgs).overrideToolchain toolchain;
        minimumToolchain =
          assert pkgs.lib.versions.majorMinor diagnostics.compilers.msrv.release == minimumRust;
          (
            (fenix.packages.${system}.toolchainOf {
              channel = diagnostics.compilers.msrv.release;
              sha256 = "sha256-mvUGEOHYJpn3ikC5hckneuGixaC+yGrkMM/liDIDgoU=";
            }).withComponents
            [
              "cargo"
              "rustc"
              "rust-std"
            ]
          ).overrideAttrs
            (previous: {
              nativeBuildInputs = (previous.nativeBuildInputs or [ ]) ++ compilerTools;
            });
        minimumCraneLib = (crane.mkLib pkgs).overrideToolchain minimumToolchain;
        src =
          let
            withoutCargoTargets = pkgs.lib.fileset.fromSource (
              pkgs.lib.cleanSourceWith {
                name = "bombay-source-without-cargo-targets";
                src = ./.;
                filter = path: type: type != "directory" || baseNameOf path != "target";
              }
            );
            sourceFiles = pkgs.lib.fileset.unions [
              (craneLib.fileset.commonCargoSources ./.)
              (pkgs.lib.fileset.fileFilter (
                file:
                file.hasExt "stderr"
                || file.hasExt "md"
                || file.hasExt "json"
                || file.hasExt "yml"
                || file.hasExt "yaml"
                || file.name == "clippy.toml"
              ) ./.)
              ./.cargo/mutants.toml
              ./.config/nextest.toml
              ./tests/transport-custody/certificates
              (pkgs.lib.fileset.maybeMissing ./crates/bombay/tests/remote_export_whitebox/schedule.proptest-regressions)
              (pkgs.lib.fileset.maybeMissing ./crates/bombay/tests/application_clients/outbound/overlap.proptest-regressions)
              (pkgs.lib.fileset.maybeMissing ./crates/bombay-engine/tests/driver-law-evidence.sh)
              (pkgs.lib.fileset.maybeMissing ./crates/bombay/tests/actor-execution-law-evidence.sh)
              ./nix/references.sh
              ./tools/references.sh
              ./flake.nix
              (pkgs.lib.fileset.maybeMissing ./.cargo/mutants-baseline.json)
            ];
            buildOutputs = pkgs.lib.fileset.unions [
              (pkgs.lib.fileset.maybeMissing ./.direnv)
              (pkgs.lib.fileset.maybeMissing ./.serena)
              (pkgs.lib.fileset.maybeMissing ./mutants.out)
              (pkgs.lib.fileset.maybeMissing ./mutants.out.old)
              (pkgs.lib.fileset.maybeMissing ./architecture)
              (pkgs.lib.fileset.maybeMissing ./.agents)
              (pkgs.lib.fileset.maybeMissing ./.claude)
              (pkgs.lib.fileset.maybeMissing ./.githooks)
              (pkgs.lib.fileset.maybeMissing ./justfile)
              (pkgs.lib.fileset.maybeMissing ./deny.toml)
            ];
          in
          pkgs.lib.fileset.toSource {
            root = ./.;
            fileset = pkgs.lib.fileset.difference (pkgs.lib.fileset.intersection sourceFiles withoutCargoTargets) buildOutputs;
          };
        # Cargo embeds its public guide, while repository-policy tests also
        # inspect the other Markdown records.
        cargoSrc = pkgs.lib.fileset.toSource {
          root = ./.;
          fileset = pkgs.lib.fileset.difference (pkgs.lib.fileset.fromSource src) (
            pkgs.lib.fileset.fileFilter (
              file:
              file.hasExt "md"
              && !(builtins.elem file.name [
                "README.md"
                "user-facing-api.md"
              ])
            ) ./.
          );
        };
        registrySources = pkgs.lib.unique (
          map (package: package.source) (
            builtins.filter (
              package: package ? source && pkgs.lib.hasPrefix "registry+" package.source
            ) (builtins.fromTOML (builtins.readFile ./Cargo.lock)).package
          )
        );
        registryDiagnosticMappings = pkgs.lib.concatMapStringsSep " " (
          source:
          "--remap-path-prefix=$cargoVendorDir/${builtins.hashString "sha256" source}=/registry/src/index.crates.io-${
            builtins.substring 0 16 (builtins.hashString "sha256" source)
          }"
        ) registrySources;
        commonArgs = {
          src = cargoSrc;
          pname = "bombay-workspace";
          version = "0.1.0";
          strictDeps = true;
          # Only cache providers and the default build export Cargo targets.
          doInstallCargoArtifacts = false;
          # Check artifacts retain assertions and failures without debugger data.
          env.CARGO_PROFILE_DEV_DEBUG = "0";
          env.CARGO_PROFILE_TEST_DEBUG = "0";
          env.CARGO_INCREMENTAL = "0";
          preFixup = ''
            source ${./nix/references.sh}
          '';
          # trybuild replaces RUSTFLAGS; keep registry diagnostics independent
          # of Nix store hashes without remapping repository coverage paths.
          preBuild = ''
            export RUSTC_WRAPPER="$TMPDIR/rustc-registry-diagnostics"
            cat > "$RUSTC_WRAPPER" <<SCRIPT
            #!${pkgs.runtimeShell}
            exec "\$@" ${registryDiagnosticMappings}
            SCRIPT
            chmod +x "$RUSTC_WRAPPER"
          '';
        };
        cargoArtifacts = craneLib.buildDepsOnly commonArgs;
        counter050Source = pkgs.fetchFromGitHub {
          owner = "devrandom-labs";
          repo = "bombay";
          rev = "940f77eb4674592b80e9987f8e2c008d35b47128";
          hash = "sha256-cWAVcCz1XuoN/9vZqBvFp9DOHIZ3GudB4JtVhamPuDQ=";
        };
        counter050 =
          profile:
          let
            arguments = {
              src = counter050Source;
              pname = "bombay-remote-counter-runtime-0.5";
              version = "0.5.0";
              strictDeps = true;
              CARGO_PROFILE = profile;
              cargoExtraArgs = "--locked -p bombay-example-remote-counter --bin bombay-example-remote-counter";
              doCheck = false;
              env = {
                CARGO_PROFILE_DEV_DEBUG = "0";
                CARGO_PROFILE_TEST_DEBUG = "0";
                CARGO_INCREMENTAL = "0";
              };
            };
          in
          craneLib.buildPackage (
            arguments
            // {
              cargoArtifacts = craneLib.buildDepsOnly arguments;
              doInstallCargoArtifacts = false;
              postInstall = ''
                mkdir -p "$out/share/runtime-0.5"
                cp "$cargoBuildLog" "$out/share/runtime-0.5/build.jsonl"
                cargo metadata --locked --format-version 1 > "$out/share/runtime-0.5/metadata.json"
                rustc --version --verbose > "$out/share/runtime-0.5/rustc.txt"
                cargo --version > "$out/share/runtime-0.5/cargo.txt"
              '';
            }
          );
        counter050Debug = counter050 "dev";
        counter050Release = counter050 "release";
        harnessTools = [
          pkgs.ast-grep
          pkgs.oxigraph
          pkgs.jq
          pkgs.taplo
          pkgs.fd
          pkgs.git
        ]
        ++ pkgs.lib.optional pkgs.stdenv.hostPlatform.isLinux pkgs.util-linux;
        counter050Paths = {
          BOMBAY_REMOTE_COUNTER_050_DEBUG = "${counter050Debug}/bin/bombay-example-remote-counter";
          BOMBAY_REMOTE_COUNTER_050_RELEASE = "${counter050Release}/bin/bombay-example-remote-counter";
        };
        workspaceTests =
          partition:
          craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit src cargoArtifacts;
              pnameSuffix = "-test-${toString partition}";
              nativeBuildInputs = [ pkgs.cargo-nextest ];
              env = commonArgs.env // {
                inherit (counter050Paths) BOMBAY_REMOTE_COUNTER_050_RELEASE;
              };
              buildPhaseCargoCommand = ''
                cargo nextest run --locked --workspace --all-targets --no-fail-fast --cargo-profile "$CARGO_PROFILE" \
                  --partition hash:${toString partition}/3 -E 'not kind(bench)'
              ''
              # Standalone benchmarks do not implement Nextest's test-list protocol.
              + pkgs.lib.optionalString (partition == 3) ''
                cargoWithProfile test --locked --workspace --bench '*'
              '';
            }
          );
        domainMutants = craneLib.mkCargoDerivation (
          commonArgs
          // {
            inherit src cargoArtifacts;
            pnameSuffix = "-domain-mutants";
            nativeBuildInputs = [
              pkgs.cargo-mutants
              pkgs.cargo-nextest
            ];
            buildPhaseCargoCommand = ''
              set -o pipefail
              campaign_status=0
              cargo-mutants mutants \
                --package bombay-domain-wire --package bombay-domain-auth \
                --package bombay-domain-durable --package bombay-domain-placement \
                --test-tool nextest --test-workspace false --jobs 2 \
                --no-shuffle --colors never \
                --minimum-test-timeout 30 \
                --output "$out" -- --profile domain-mutants || campaign_status=$?
              cargo run --locked --release -p mutants-gate -- \
                check "$out/mutants.out" "$PWD/.cargo/domain-mutants-baseline.json" \
                | tee "$out/domain-mutants-gate-report.txt"
              # Exit 2 reports survivors, which the baseline check above judges.
              case "$campaign_status" in
                0|2) ;;
                *) exit "$campaign_status" ;;
              esac
            '';
            doCheck = false;
          }
        );
        minimumCargoArtifacts = minimumCraneLib.buildDepsOnly (
          commonArgs // { cargoExtraArgs = "--locked ${diagnosticCargoArgs}"; }
        );
        minimumRemoteCargoArtifacts = minimumCraneLib.buildDepsOnly (
          commonArgs // { cargoExtraArgs = "--locked ${minimumRemoteCargoArgs}"; }
        );
        protectedCounterVendor = craneLib.vendorCargoDeps {
          src = cargoSrc;
          cargoLock = ./tests/transport-custody/Cargo.lock;
        };

        durableEntityVendor = craneLib.vendorCargoDeps {
          src = cargoSrc;
          cargoLock = ./examples/durable-entity/Cargo.lock;
        };

        # Miri and fuzzing stay opt-in so the default shell remains stable.
        miriToolchain =
          (fenix.packages.${system}.toolchainOf {
            channel = "nightly";
            date = "2026-06-15";
            sha256 = "sha256-oXipquOa/9M0uuo8wGuRaY2+ZqLGywZOOnRK05Mm0a0=";
          }).withComponents
            [
              "cargo"
              "rustc"
              "rust-src"
              "rust-std"
              "miri"
            ];
      in
      {
        checks = {
          architecture-rules =
            pkgs.runCommand "bombay-architecture-rules"
              {
                nativeBuildInputs = [
                  pkgs.ast-grep
                  pkgs.oxigraph
                  pkgs.jq
                  pkgs.taplo
                ];
                src = pkgs.lib.fileset.toSource {
                  root = ./.;
                  fileset = pkgs.lib.fileset.unions [
                    ./Cargo.toml
                    ./architecture
                    ./.config/nextest.toml
                    ./crates
                    ./examples
                    ./tests
                    ./tools
                  ];
                };
              }
              ''
                cd "$src"
                bash architecture/check.sh rules
                touch "$out"
              '';
          architecture-tests =
            pkgs.runCommand "bombay-architecture-tests"
              {
                nativeBuildInputs = harnessTools;
                src = pkgs.lib.fileset.toSource {
                  root = ./.;
                  fileset = pkgs.lib.fileset.unions [
                    ./architecture
                    ./.agents/agents/harness-owner.md
                    ./.agents/hooks.json
                    ./.claude/agents/harness-owner.md
                  ];
                };
              }
              ''
                cd "$src"
                bash architecture/check.sh tests
                touch "$out"
              '';
          cargo-deny = craneLib.cargoDeny (
            commonArgs
            // {
              src = pkgs.lib.fileset.toSource {
                root = ./.;
                fileset = pkgs.lib.fileset.unions [
                  (pkgs.lib.fileset.fromSource cargoSrc)
                  ./deny.toml
                ];
              };
            }
          );
          bombay-output-references =
            pkgs.runCommand "bombay-output-references"
              (
                {
                  nativeBuildInputs = [
                    pkgs.bash
                    pkgs.coreutils
                    pkgs.findutils
                    pkgs.gnugrep
                    pkgs.unixtools.locale
                  ];
                  inherit (commonArgs) preFixup;
                }
                // pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
                  LOCALE_ARCHIVE = "${pkgs.glibcLocales}/lib/locale/locale-archive";
                }
              )
              ''
                bash ${src}/tools/references.sh ${src}/nix/references.sh
                mkdir "$out"
              '';
          bombay-build = craneLib.cargoBuild (
            commonArgs
            // {
              inherit cargoArtifacts;
              doInstallCargoArtifacts = true;
              cargoExtraArgs = "--workspace --all-targets";
            }
          );
          bombay-test-1 = workspaceTests 1;
          bombay-test-2 = workspaceTests 2;
          bombay-test-3 = workspaceTests 3;
          bombay-minimum-compiler = minimumCraneLib.cargoTest (
            commonArgs
            // {
              cargoArtifacts = minimumCargoArtifacts;
              patches = [ ./crates/bombay/tests/compile/diagnostics/minimum.patch ];
              cargoTestExtraArgs =
                "${diagnosticCargoArgs} "
                + pkgs.lib.concatMapStringsSep " " (target: "--test ${pkgs.lib.escapeShellArg target}") (
                  builtins.attrNames diagnostics.targets
                );
              preCheck = ''
                rustc --version --verbose
                cargo --version
              '';
            }
          );
          bombay-minimum-remote = minimumCraneLib.cargoTest (
            commonArgs
            // {
              cargoArtifacts = minimumRemoteCargoArtifacts;
              patches = [ ./crates/bombay/tests/compile/diagnostics/minimum.patch ];
              cargoTestExtraArgs = "${minimumRemoteCargoArgs} --test remote_surface";
              preCheck = ''
                rustc --version --verbose
                cargo --version
              '';
            }
          );
          bombay-child-no-default-features = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = "cargo test --locked -p bombay-rs --no-default-features --test application_children";
            }
          );
          bombay-child-all-features = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = "cargo test --locked -p bombay-rs --all-features --test application_children";
            }
          );
          bombay-remote-debug = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              env = commonArgs.env // {
                RUSTDOCFLAGS = "--deny warnings";
                RUST_LOG = "zenoh::api::session=info,zenoh::net::runtime=trace,zenoh_transport=trace,zenoh_link_tls=debug";
              };
              buildPhaseCargoCommand = ''
                cargo test --locked -p bombay-rs --features remote --lib --test remote_verification --test remote_ingress --test remote_metadata --test remote_json --test remote_surface --test remote_node --test remote_startup_baseline --test application_clients --test node_outcome --test node_borrowing --test actor_interface --test fixed_supervisor_recovery -- --nocapture > "remote-debug.stdout.log" 2> "remote-debug.stderr.log" || {
                  cargo_status=$?
                  cat "remote-debug.stdout.log"
                  cat "remote-debug.stderr.log"
                  exit "$cargo_status"
                }
                cat "remote-debug.stdout.log"
                cat "remote-debug.stderr.log"
                grep -Fx 'test application::node::tests::requests::recorded_live_requester_stores_checked_read_reply ... ok' "remote-debug.stdout.log"
                grep -Fx 'test application::node::tests::requests::scheduled_live_requester_stores_checked_read_reply ... ok' "remote-debug.stdout.log"
                grep -Fx 'test application::node::tests::requests::recorded_cold_protection_preserves_requests_and_replay ... ok' "remote-debug.stdout.log"
                grep -Fx 'test application::node::tests::requests::scheduled_cold_protection_preserves_requests_and_replay ... ok' "remote-debug.stdout.log"
                grep -Fx 'test application::node::tests::protection::recorded_outbound_request_protection_refuses_untrusted_declarations ... ok' "remote-debug.stdout.log"
                grep -Fx 'test application::node::tests::protection::scheduled_outbound_request_protection_refuses_untrusted_declarations ... ok' "remote-debug.stdout.log"
                cargo clippy --locked -p bombay-rs --features remote --all-targets -- --deny warnings
                cargo doc --locked -p bombay-rs --features remote --no-deps
              '';
            }
          );
          bombay-remote-release = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = ''
                cargo test --locked --release -p bombay-rs --features remote --lib --test remote_verification --test remote_ingress --test remote_metadata --test remote_json --test remote_surface --test remote_node --test remote_startup_baseline --test application_clients --test node_outcome --test node_borrowing --test actor_interface --test fixed_supervisor_recovery > "remote-release.log" 2>&1 || {
                  cargo_status=$?
                  cat "remote-release.log"
                  exit "$cargo_status"
                }
                cat "remote-release.log"
                grep -Fx 'test application::node::tests::requests::recorded_live_requester_stores_checked_read_reply ... ok' "remote-release.log"
                grep -Fx 'test application::node::tests::requests::scheduled_live_requester_stores_checked_read_reply ... ok' "remote-release.log"
                grep -Fx 'test application::node::tests::requests::recorded_cold_protection_preserves_requests_and_replay ... ok' "remote-release.log"
                grep -Fx 'test application::node::tests::requests::scheduled_cold_protection_preserves_requests_and_replay ... ok' "remote-release.log"
                grep -Fx 'test application::node::tests::protection::recorded_outbound_request_protection_refuses_untrusted_declarations ... ok' "remote-release.log"
                grep -Fx 'test application::node::tests::protection::scheduled_outbound_request_protection_refuses_untrusted_declarations ... ok' "remote-release.log"
              '';
            }
          );
          bombay-fmt = craneLib.cargoFmt commonArgs;
          bombay-clippy = craneLib.cargoClippy (
            commonArgs
            // {
              inherit cargoArtifacts;
              cargoClippyExtraArgs = "--workspace --all-targets --features bombay-runtime/remote -- --deny warnings";
            }
          );
          bombay-doc = craneLib.cargoDoc (
            commonArgs
            // {
              inherit cargoArtifacts;
              env = commonArgs.env // {
                RUSTDOCFLAGS = "--deny warnings";
              };
              cargoDocExtraArgs = "--workspace --no-deps";
            }
          );
          bombay-doctest = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = "cargo test --locked --workspace --doc";
            }
          );
          bombay-owner-coverage = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit src;
              inherit cargoArtifacts;
              env = commonArgs.env // {
                inherit (counter050Paths) BOMBAY_REMOTE_COUNTER_050_DEBUG;
              };
              nativeBuildInputs = [
                pkgs.cargo-llvm-cov
                pkgs.jq
              ];
              buildPhaseCargoCommand = ''
                mkdir -p "$out"
                cargo llvm-cov --locked --workspace --all-targets \
                  --json --output-path "$out/coverage.json"
                set -o pipefail
                jq -ers '
                  if length != 1 then error("expected one coverage JSON document") else .[0] end
                  | if type != "object" or (.data | type) != "array" then
                      error("expected coverage data array")
                    elif any(.data[]; type != "object" or (.files | type) != "array") then
                      error("expected coverage file arrays")
                    else . end
                  | [.data[].files[]] as $files
                  | if any($files[]; type != "object" or (.filename | type) != "string") then
                      error("expected coverage files with names")
                    else . end
                  | {
                      "crates/bombay-engine/src/driver.rs": 90,
                      "crates/bombay/src/actor_execution.rs": 93,
                      "crates/bombay/src/actor_outcome.rs": 90,
                      "crates/bombay/src/observe/mod.rs": 90
                    }
                  | to_entries
                  | map(
                      . as $floor
                      | [$files[] | select(
                          (.filename | gsub("\\\\"; "/")) | endswith("/" + $floor.key)
                        )] as $owners
                      | if ($owners | length) != 1 then
                          error("\($floor.key): expected one owner report, found \($owners | length)")
                        else
                          $owners[0].summary.lines as $lines
                          | if ($lines.count | type) != "number"
                              or ($lines.covered | type) != "number"
                              or $lines.count <= 0 or $lines.covered < 0
                              or $lines.covered > $lines.count
                              or ($lines.count | floor) != $lines.count
                              or ($lines.covered | floor) != $lines.covered
                              # Keep both percentage products exact in jq arithmetic.
                              or $lines.count > 90071992547409 then
                              error("\($floor.key): invalid line accounting")
                            elif 100 * $lines.covered < $floor.value * $lines.count then
                              error("\($floor.key): line coverage below \($floor.value)%")
                            else
                              "\($floor.key): \($lines.covered)/\($lines.count) lines, floor \($floor.value)%"
                            end
                        end
                    )
                  | .[]
                ' "$out/coverage.json" | tee "$out/owner-coverage.txt"
              '';
              doInstallCargoArtifacts = false;
              doCheck = false;
            }
          );
          domain-mutants = domainMutants;
          bombay-entity-loom = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              RUSTFLAGS = "--cfg bombay_entity_loom";
              buildPhaseCargoCommand = "cargo test --locked -p bombay-rs --test entity_loom_local --release";
            }
          );
          bombay-observe-loom = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              RUSTFLAGS = "--cfg loom";
              LOOM_MAX_PREEMPTIONS = "3";
              buildPhaseCargoCommand = "cargo test --locked -p observe-tests --lib --release";
            }
          );
          bombay-driver-law-evidence = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit src;
              inherit cargoArtifacts;
              nativeBuildInputs = [
                pkgs.jq
                pkgs.perl
              ];
              buildPhaseCargoCommand = ''
                mkdir -p "$out"
                bash crates/bombay-engine/tests/driver-law-evidence.sh --output "$out"
              '';
              doInstallCargoArtifacts = false;
              doCheck = false;
            }
          );
          bombay-actor-execution-law-evidence = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              nativeBuildInputs = [
                pkgs.jq
                pkgs.perl
              ];
              buildPhaseCargoCommand = ''
                mkdir -p "$out"
                bash crates/bombay/tests/actor-execution-law-evidence.sh --output "$out"
              '';
              doInstallCargoArtifacts = false;
              doCheck = false;
            }
          );
          bombay-panic-unwind = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              RUSTFLAGS = "-C panic=unwind";
              buildPhaseCargoCommand = "cargo test --locked -p bombay-rs drops_driver_before_exactly_one_terminal_classification";
            }
          );
          bombay-panic-abort-rejected = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = ''
                set +e
                output="$(RUSTFLAGS='-C panic=abort' cargo check --locked -p bombay-rs 2>&1)"
                status="$?"
                set -e
                test "$status" -ne 0
                printf '%s\n' "$output" | grep -F "bombay requires panic=unwind to classify actor panics and complete terminal retirement"
              '';
            }
          );
          bombay-example-entity = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = ''
                cargo test --locked -p bombay-example-entity
                cargo run --locked -p bombay-example-entity
              '';
            }
          );
          bombay-example-durable-entity = craneLib.mkCargoDerivation (
            commonArgs
            // {
              cargoArtifacts = null;
              cargoVendorDir = durableEntityVendor;
              src = pkgs.lib.fileset.toSource {
                root = ./.;
                fileset = pkgs.lib.fileset.unions [
                  (pkgs.lib.fileset.fromSource cargoSrc)
                  ./deny.toml
                ];
              };
              nativeBuildInputs = [ pkgs.cargo-deny ];
              buildPhaseCargoCommand = ''
                cargo deny --locked --offline --manifest-path examples/durable-entity/Cargo.toml check bans licenses sources
                cargo fmt --manifest-path examples/durable-entity/Cargo.toml -- --check
                cargo clippy --manifest-path examples/durable-entity/Cargo.toml --locked --all-targets -- --deny warnings
                cargo test --manifest-path examples/durable-entity/Cargo.toml --locked
              '';
            }
          );
          bombay-example-counter = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = ''
                cargo test --locked -p bombay-example-counter
                cargo run --locked -p bombay-example-counter
                cargo check --locked -p bombay-rs --no-default-features --lib
                cargo tree --locked -p bombay-rs --no-default-features --edges normal > local-tree.log
                if grep -F 'bombay-zenoh' local-tree.log; then
                  echo "local-only runtime unexpectedly enables the remote SDK" >&2
                  exit 1
                fi
              '';
            }
          );
          bombay-example-remote-counter = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              env = commonArgs.env // counter050Paths;
              # Both roles require an assignment operator; package tests own
              # their real subprocess exchange and cleanup.
              buildPhaseCargoCommand = ''
                cargo test --locked -p bombay-example-remote-counter
                cargo test --locked --release -p bombay-example-remote-counter
              '';
            }
          );
          bombay-protected-counter = craneLib.mkCargoDerivation (
            commonArgs
            // {
              cargoArtifacts = null;
              cargoVendorDir = protectedCounterVendor;
              buildPhaseCargoCommand = ''
                cargo test --manifest-path tests/transport-custody/Cargo.toml --locked --test protected_counter -- --nocapture
                cargo test --manifest-path tests/transport-custody/Cargo.toml --locked --release --test protected_counter -- --nocapture
                cargo test --manifest-path tests/transport-custody/Cargo.toml --locked --features protected-transport --test protected_counter public_node_
                cargo test --manifest-path tests/transport-custody/Cargo.toml --locked --features protected-transport --release --test protected_counter public_node_
                for profile in debug release; do
                  profile_arguments=()
                  if [[ "$profile" == release ]]; then profile_arguments+=(--release); fi
                  cargo test --manifest-path tests/transport-custody/Cargo.toml --locked --features protected-transport --test protected_counter "''${profile_arguments[@]}" public_node::hosting::same_address_foreign_child_keeps_its_owning_application -- --exact > "hosting-$profile.log" 2>&1
                  cat "hosting-$profile.log"
                  grep -F 'test public_node::hosting::same_address_foreign_child_keeps_its_owning_application ... ok' "hosting-$profile.log"
                  grep -F 'test result: ok. 1 passed; 0 failed; 0 ignored;' "hosting-$profile.log"
                  cargo test --manifest-path tests/transport-custody/Cargo.toml --locked --features protected-transport --test protected_counter "''${profile_arguments[@]}" public_node::hosting::unhosted_export_clients_preserve_exact_application_ownership -- --exact > "unhosted-$profile.log" 2>&1
                  cat "unhosted-$profile.log"
                  grep -F 'test public_node::hosting::unhosted_export_clients_preserve_exact_application_ownership ... ok' "unhosted-$profile.log"
                  grep -F 'test result: ok. 1 passed; 0 failed; 0 ignored;' "unhosted-$profile.log"
                  cargo test --manifest-path tests/transport-custody/Cargo.toml --locked --features protected-transport --test protected_counter "''${profile_arguments[@]}" sharing:: > "sharing-$profile.log" 2>&1
                  cat "sharing-$profile.log"
                  grep -Fx 'test sharing::recorded_receipt_sharing_preserves_originals ... ok' "sharing-$profile.log"
                  grep -Fx 'test sharing::scheduled_receipt_sharing_preserves_originals ... ok' "sharing-$profile.log"
                  grep -F 'test result: ok. 2 passed; 0 failed; 0 ignored;' "sharing-$profile.log"
                done
                cargo test --manifest-path tests/transport-custody/Cargo.toml --locked --features protected-transport --test protected_counter remote_counter::native_ -- --test-threads=1
                cargo test --manifest-path tests/transport-custody/Cargo.toml --locked --features protected-transport --release --test protected_counter remote_counter::native_ -- --test-threads=1
                cargo fmt --manifest-path tests/transport-custody/Cargo.toml --all -- --check
                cargo clippy --manifest-path tests/transport-custody/Cargo.toml --locked --test protected_counter -- --deny warnings
                cargo clippy --manifest-path tests/transport-custody/Cargo.toml --locked --features protected-transport --test protected_counter -- --deny warnings
              '';
            }
          );
          bombay-example-actor-templates = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = ''
                cargo test --locked -p bombay-example-actor-templates
                cargo run --locked -p bombay-example-actor-templates
              '';
            }
          );
          bombay-example-application-topology = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = ''
                cargo test --locked -p bombay-example-application-topology
                cargo run --locked -p bombay-example-application-topology
              '';
            }
          );
          bombay-example-supervision = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = ''
                cargo test --locked -p bombay-example-supervision
                cargo run --locked -p bombay-example-supervision
              '';
            }
          );
          bombay-example-worker-pool = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              buildPhaseCargoCommand = ''
                cargo test --locked -p bombay-example-worker-pool
                cargo run --locked -p bombay-example-worker-pool
              '';
            }
          );
          bombay-example-axum = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              # The executable is a long-running HTTP server; its deterministic
              # router and Behavior boundary are exercised by package tests.
              buildPhaseCargoCommand = "cargo test --locked -p bombay-example-axum";
            }
          );
        };

        packages = rec {
          default = self.checks.${system}.bombay-build;
          dependencies = pkgs.linkFarm "bombay-dependencies" {
            default = cargoArtifacts;
            minimum = minimumCargoArtifacts;
            minimum-remote = minimumRemoteCargoArtifacts;
          };
          driver-law-evidence = self.checks.${system}.bombay-driver-law-evidence;
          actor-execution-law-evidence = self.checks.${system}.bombay-actor-execution-law-evidence;
          coverage = craneLib.cargoLlvmCov (
            commonArgs
            // {
              inherit src;
              inherit cargoArtifacts;
              cargoLlvmCovCommand = "test";
              cargoLlvmCovExtraArgs = "--workspace --all-targets --html --output-dir $out";
            }
          );
          # Expensive verification remains available without slowing the
          # required `nix flake check` path.
          mutants = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit src;
              inherit cargoArtifacts;
              pnameSuffix = "-mutants";
              nativeBuildInputs = [
                pkgs.cargo-mutants
                pkgs.cargo-nextest
              ];
              buildPhaseCargoCommand = ''
                set -o pipefail
                export CARGO_INCREMENTAL=0
                PROPTEST_CASES=64 cargo-mutants mutants \
                  --package bombay-rs --package bombay-engine \
                  --all-features \
                  --test-tool nextest --test-workspace false --jobs 2 \
                  --no-shuffle --colors never \
                  --minimum-test-timeout 180 \
                  --output "$out" -- --profile mutants || true
                cargo run --release -p mutants-gate -- \
                  check "$out/mutants.out" "$PWD/.cargo/mutants-baseline.json" \
                  | tee "$out/mutants-gate-report.txt"
              '';
              doInstallCargoArtifacts = false;
              doCheck = false;
            }
          );
          # Copy result/mutants-baseline.json into the repository only after
          # reviewing the complete sweep.
          mutants-sweep = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit src;
              inherit cargoArtifacts;
              pnameSuffix = "-mutants-sweep";
              nativeBuildInputs = [
                pkgs.cargo-mutants
                pkgs.cargo-nextest
              ];
              buildPhaseCargoCommand = ''
                export CARGO_INCREMENTAL=0
                PROPTEST_CASES=64 cargo-mutants mutants \
                  --package bombay-rs --package bombay-engine \
                  --all-features \
                  --test-tool nextest --test-workspace false --jobs 2 \
                  --no-shuffle --colors never \
                  --minimum-test-timeout 180 \
                  --output "$out" -- --profile mutants || true
                cargo run --release -p mutants-gate -- \
                  emit-baseline "$out/mutants.out" "$PWD/.cargo/mutants-baseline.json" \
                  > "$out/mutants-baseline.json"
                cp -f "$out/mutants.out/missed.txt" "$out/missed.txt" 2>/dev/null || true
                cp -f "$out/mutants.out/timeout.txt" "$out/timeout.txt" 2>/dev/null || true
              '';
              doInstallCargoArtifacts = false;
              doCheck = false;
            }
          );
          # On-demand Criterion and allocation verification.
          performance = craneLib.mkCargoDerivation (
            commonArgs
            // {
              inherit cargoArtifacts;
              pnameSuffix = "-performance";
              buildPhaseCargoCommand = ''
                set -o pipefail
                mkdir -p "$out"
                cargo bench --locked -p bombay-engine --bench driver 2>&1 | tee "$out/driver.txt"
                cargo bench --locked -p bombay-rs --bench entity_directory 2>&1 | tee "$out/entity-directory.txt"
                cargo bench --locked -p bombay-rs --bench entity_lifecycle 2>&1 | tee "$out/entity-lifecycle.txt"
                cp -R target/criterion "$out/criterion"
                {
                  rustc --version --verbose
                  cargo --version --verbose
                  uname -a
                } > "$out/environment.txt"
              '';
              doInstallCargoArtifacts = false;
              doCheck = false;
            }
          );
        };

        formatter = pkgs.nixfmt;

        devShells.default = craneLib.devShell {
          checks = self.checks.${system};
          env = counter050Paths;
          packages = with pkgs; [
            toolchain
            fenix.packages.${system}.rust-analyzer
            ast-grep
            bacon
            cargo-deny
            cargo-edit
            cargo-expand
            cargo-llvm-cov
            cargo-nextest
            cargo-mutants
            cowsay
            fd
            figlet
            gh
            jq
            just
            lolcat
            nixfmt
            oxigraph
            perl
            ripgrep
            shellcheck
            taplo
            tree
          ];
          shellHook = ''
            if [[ $- == *i* ]]; then
              REPO_NAME=$(basename "$PWD")
              DISPLAY_NAME=$(printf '%s' "$REPO_NAME" | awk '{ print toupper(substr($0, 1, 1)) substr($0, 2) }')

              figlet -f doom "$DISPLAY_NAME" | lolcat -a -d 2
              cowsay -f dragon-and-cow "Welcome to $DISPLAY_NAME on ${system}" | lolcat
              printf '  %s\n' "$(rustc --version)" "$(cargo --version)" "$(nix --version)"
            fi
          '';
        };

        # `nix develop .#harness` runs the harness self-tests without the Rust builds.
        devShells.harness = pkgs.mkShell {
          packages = harnessTools ++ pkgs.lib.optional pkgs.stdenv.hostPlatform.isLinux pkgs.procps;
        };

        devShells.release = pkgs.mkShell {
          packages = [
            toolchain
            pkgs.git
            pkgs.gh
            pkgs.jq
          ];
        };

        # `nix develop .#miri` — the MIRI lane's toolchain, on demand.
        devShells.miri = pkgs.mkShell {
          packages = [ miriToolchain ];
          shellHook = ''
            echo "bombay MIRI shell — nightly, on-demand only."
            echo "  cargo miri setup"
            echo "  MIRIFLAGS=\"-Zmiri-many-seeds=0..8\" cargo miri test -p bombay-rs"
          '';
        };

        # `nix develop .#fuzz` — coverage-guided Engine and Observe operations.
        devShells.fuzz = pkgs.mkShell {
          packages = [
            miriToolchain
            pkgs.cargo-fuzz
          ];
          LD_LIBRARY_PATH = pkgs.lib.optionalString pkgs.stdenv.isLinux (
            pkgs.lib.makeLibraryPath [ pkgs.stdenv.cc.cc.lib ]
          );
          shellHook = ''
            echo "bombay fuzz shell — nightly, on-demand only."
            echo "  cd tests/engine-fuzz && cargo fuzz run causal_turns"
            echo "  cd tests/observe-fuzz && cargo fuzz run ops"
          '';
        };
      }
    );
}
