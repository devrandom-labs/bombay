#!/usr/bin/env bash
# Self-test of architecture/dx-audit.sh.
set -euo pipefail

audit=${1:-$PWD/architecture/dx-audit.sh}
bash "$audit" > /dev/null

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT

if bash "$audit" a b 2> "$work/err"; then exit 1; fi
grep -Fxq 'Usage: dx-audit.sh [repository root]' "$work/err"

if bash "$audit" "$work/missing" 2> "$work/err"; then exit 1; fi
grep -Fq 'dx-audit: absent repository root:' "$work/err"

repo=$work/repo
mkdir -p "$repo/examples/demo/src" "$repo/crates/demo/src"
for _ in $(seq 50); do echo 'fn step() {}'; done > "$repo/examples/demo/src/main.rs"
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
#[derive(Default)]
pub struct CleanConfig {
    pub limit: usize,
}

pub struct StandardLimits {
    pub max: usize,
}

impl StandardLimits {
    pub const fn standard() -> Self {
        Self { max: 8 }
    }
}

pub mod nested {
    pub struct ScopedCapacity {
        pub slots: usize,
    }
}

impl nested::ScopedCapacity {
    pub const fn standard() -> Result<Self, &'static str> {
        Ok(Self { slots: 4 })
    }
}

pub struct JournalStore<S>(pub S);

#[cfg(test)]
mod tests {
    use std::fs::File;
    pub struct TestOnlyConfig {
        pub count: usize,
    }
    pub struct FileJournal(pub File);
}
RUST

DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" |
  grep -Fxq 'dx-audit: 1 examples within ceiling; 0/0 legacy preset gaps; zero hand-rolled storage/AID regressions'

# Bloated example (> 160 lines) fails.
for _ in $(seq 161); do echo 'fn bloated() {}'; done > "$repo/examples/demo/src/main.rs"
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'error[example-ceremony]: examples/demo/src has 161 lines (ceiling 160).' "$work/out"
for _ in $(seq 40); do echo 'fn concise() {}'; done > "$repo/examples/demo/src/main.rs"

# RawConfig must not receive credit from a later Other::standard(), even with "{" string literals.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
pub struct RawConfig {
    pub count: usize,
}

impl RawConfig {
    pub const fn brace_str(&self) -> &'static str {
        "{"
    }
}

pub struct Other;

impl Other {
    pub const fn standard() -> Self {
        Self
    }
}
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'error[missing-preset]:' "$work/out"

# Sibling modules with the same short name: b::RawConfig Default must not credit a::RawConfig.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
pub mod a {
    pub struct RawConfig {
        pub count: usize,
    }
}

pub mod b {
    #[derive(Default)]
    pub struct RawConfig {
        pub count: usize,
    }
}
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'crates/demo/src/lib.rs:a::RawConfig' "$work/out"

# A file module (mod settings;) with impl crate::settings::FileConfig earns preset credit.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
mod settings;
RUST
cat > "$repo/crates/demo/src/settings.rs" <<'RUST'
pub struct FileConfig {
    pub count: usize,
}

impl crate::settings::FileConfig {
    pub const fn standard() -> Self {
        Self { count: 1 }
    }
}
RUST
DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" |
  grep -Fq '0/0 legacy preset gaps'
rm -- "$repo/crates/demo/src/settings.rs"

# a::RawConfig::standard() returning a different module's b::RawConfig earns no credit.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
pub mod a {
    pub struct RawConfig {
        pub count: usize,
    }

    impl RawConfig {
        pub fn standard() -> Option<super::b::RawConfig> {
            None
        }
    }
}

pub mod b {
    #[derive(Default)]
    pub struct RawConfig {
        pub count: usize,
    }
}
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'crates/demo/src/lib.rs:a::RawConfig' "$work/out"

# An unqualified return type resolves from the method's module: a::RawConfig::standard()
# returning the root RawConfig earns no credit.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
pub struct RawConfig {
    pub count: usize,
}

impl Default for RawConfig {
    fn default() -> Self {
        Self { count: 0 }
    }
}

pub mod a {
    pub struct RawConfig {
        pub count: usize,
    }
}

impl a::RawConfig {
    pub fn standard() -> Option<RawConfig> {
        None
    }
}
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'crates/demo/src/lib.rs:a::RawConfig' "$work/out"
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
pub struct WrongReturnConfig {
    pub count: usize,
}

impl WrongReturnConfig {
    pub const fn standard() -> usize {
        8
    }
}
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'error[missing-preset]:' "$work/out"

# Parameterized standard(arg) does not count as a zero-argument preset.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
pub struct ParamLimits {
    pub count: usize,
}

impl ParamLimits {
    pub const fn standard(count: usize) -> Self {
        Self { count }
    }
}
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'error[missing-preset]:' "$work/out"

# File-backed JournalStore(pub std::fs::File) outside durable/ fails, while generic JournalStore<S>(pub S) passed above.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
pub struct JournalStore(pub std::fs::File);
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'error[handrolled-storage]:' "$work/out"

# Hand-rolled DiskJournal with filesystem I/O fails.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
use std::fs::OpenOptions;

pub struct DiskJournal {
    path: String,
}

impl DiskJournal {
    pub fn open(path: String) -> std::io::Result<std::fs::File> {
        OpenOptions::new().append(true).open(&path)
    }
}
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'error[handrolled-storage]:' "$work/out"

# Production FileJournal placed AFTER a closed #[cfg(test)] module still fails.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
#[cfg(test)]
mod tests {}

pub struct FileJournal;
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'error[handrolled-storage]:' "$work/out"

# Hand-rolled String/Box<str> Aid wrapper fails.
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
pub struct CustomAid(Box<str>);
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=0 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'error[handrolled-aid]:' "$work/out"

# Both same-line and split-line #[doc = "..."] Aid entries inside names! are counted, while
# AID-like text inside doc strings and comments is ignored (exact count = 5).
cat > "$repo/crates/demo/src/lib.rs" <<'RUST'
names! {
    // CommentAid in a comment must not count.
    PrincipalAid, Ord, PartialOrd;
    NodeAid;
    GrantId, Ord, PartialOrd;
    #[doc = "DocStringAid must not count."] ExtraAid;
    #[doc = "AnotherStringSaid must not count."]
    SplitAid, Ord;
}
RUST
if DX_AUDIT_PRESET_CEILING=0 DX_AUDIT_STRING_AID_CEILING=3 bash "$audit" "$repo" > "$work/out" 2>&1; then
  exit 1
fi
grep -Fq 'error[handrolled-aid]: 5 string-backed Aid/Said definitions exceed ceiling 3.' "$work/out"

echo 'dx-audit-test: example ceremony, preset ratchet, and hand-rolled storage/AID guards pass'
