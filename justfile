# Unified justfile for torrserver-rs and torrclient-rs
# Copy this file to the root of each repository.
# Shared packer script lives at: C:\ProjectBase\pack-lead.ps1

set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]

kb_root := env("PROJECT_BASE", 'C:\ProjectBase')
packer := kb_root + '\pack-lead.ps1'

# List available commands
[private]
default:
    @just --list

# Format all Rust code
fmt:
    cargo fmt -p torrserver-rs -p torrserver-android

# Check formatting without modifying files
fmt-check:
    cargo fmt -p torrserver-rs -p torrserver-android --check

# Strict Clippy gate (Tokio lock-across-await is a hard error; large futures warn)
clippy:
    cargo clippy --all-targets '--' -D warnings -D clippy::await_holding_lock -W clippy::large_futures

# Relaxed Clippy for early prototyping (allows dead_code/unused warnings)
clippy-dev:
    cargo clippy --all-targets '--' -D clippy::await_holding_lock -W clippy::large_futures

# Run workspace tests (pass optional filter, e.g.: just test cache)
test *args='':
    cargo test {{args}}

# Run vendored librqbit library unit tests
test-rqbit *args='':
    cargo test -p librqbit --lib {{args}} -- --test-threads=1

# Mandatory local verification gate before finishing a task or running review
check: fmt-check clippy test test-rqbit

# Pack repo code + C:\ProjectBase KB + docs/ai into docs/ai/LEAD_CONTEXT.md
# Optional path filter, e.g.: just pack-lead src/cache src/api
pack-lead *paths='':
    $p = '{{paths}}'.Trim(); if ($p) { powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "{{packer}}" -KbRoot "{{kb_root}}" -IncludePaths $p } else { powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "{{packer}}" -KbRoot "{{kb_root}}" }

# Same as pack-lead, plus deep C:\ProjectBase\<Project>\kb\*.md files
pack-lead-kb *paths='':
    $p = '{{paths}}'.Trim(); if ($p) { powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "{{packer}}" -KbRoot "{{kb_root}}" -IncludePaths $p -IncludeDeepKb } else { powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "{{packer}}" -KbRoot "{{kb_root}}" -IncludeDeepKb }

# Same as pack-lead, preserving full #[cfg(test)] mod tests bodies
pack-lead-tests *paths='':
    $p = '{{paths}}'.Trim(); if ($p) { powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "{{packer}}" -KbRoot "{{kb_root}}" -IncludePaths $p -IncludeTests } else { powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "{{packer}}" -KbRoot "{{kb_root}}" -IncludeTests }

# Compact pack for external lead: KB + docs/ai + tree + full git diff (no full source dump)
pack-review:
    powershell.exe -NoLogo -NoProfile -ExecutionPolicy Bypass -File "{{packer}}" -KbRoot "{{kb_root}}" -DiffOnly

# Remove generated lead context dump
clean-context:
    if (Test-Path -LiteralPath "docs/ai/LEAD_CONTEXT.md") { Remove-Item -LiteralPath "docs/ai/LEAD_CONTEXT.md" -Force }