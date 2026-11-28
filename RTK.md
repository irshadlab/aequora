# RTK - Rust Token Killer (Codex CLI)

Use RTK's token-optimized proxies for noisy shell commands when the corresponding proxy exists.

```bash
rtk git status
rtk rg "OperationEnvelope" crates
rtk cargo check --workspace --all-features
rtk cargo test --workspace --all-features
rtk cargo clippy --workspace --all-targets --all-features -- -D warnings
```

Use the underlying command **directly** (do not wrap it in `rtk proxy` or `rtk bypass`, which do not filter output and only add command overhead) when RTK has no compatible filter (such as `python3`, `sed`, `tail -c`) or when exact, unfiltered output is required. For reading files, prefer native file-reading tools or `rtk read`. On failure, inspect RTK's retained full output before rerunning the command.

```bash
rtk gain
rtk gain --history
```
