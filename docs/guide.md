# Operator and Miner Guide

This guide covers installing, running, mining into, backing up, and withdrawing from a G2Pool node. For protocol and cryptography details, see [How G2Pool works](architecture.md).

## 1. Installing

G2Pool embeds a Grin node and Grin wallet in a single binary, so you do not need a separate `grin` or `grin-wallet` installation.

Download a prebuilt binary for Linux, macOS, or Windows from [GitHub Releases](https://github.com/G2Pool/G2Pool/releases), or build from source. Building from source requires a Rust toolchain, a C compiler (`gcc` or `clang`), and `pkg-config`:

```sh
cargo install --path . --locked
g2pool --version
```

For headless servers where you do not want terminal UI dependencies compiled in, build without default features:

```sh
cargo install --path . --locked --no-default-features
```

## 2. Running G2Pool

Start on mainnet (pass `--network testnet` for Grin testnet):

```sh
g2pool
```

G2Pool opens its terminal UI when both stdin and stdout are interactive terminals. It runs headless automatically under service managers such as `systemd`, or whenever `--no-tui` is passed (or when built without the `tui` feature).

On first startup, G2Pool binds the local Stratum server, starts the embedded Grin node to sync the blockchain, creates a local Grin wallet, and connects to G2Pool peers to sync the sharechain. Once Grin finishes syncing, G2Pool builds its initial payout catalogue locally from the wallet seed and begins serving Stratum work.

### Terminal UI

The TUI refreshes every second across four tabs:

- **Pool (`1`):** Current mining job and difficulty, connected worker summary, share counts, estimated next payout, sharechain peers and tip, database usage, listen addresses, and embedded Grin sync state.
- **Workers (`2`):** Per-rig table for online and recently offline Stratum miners.
- **Wallet (`3`):** Verified height, balances, tracked outputs, and the Slatepack withdrawal panel.
- **Events (`4`):** Live node, mining, and wallet log tail. Scrolling up pauses auto-follow; `End` resumes following.

Active warnings (such as low disk space or wallet errors) appear in a yellow **Warnings** box at the bottom.

- Switch tabs with `Tab`, `Shift+Tab`, or `1` through `4`.
- Scroll with arrow keys, `PageUp`, `PageDown`, `Home`, or `End`.
- Shut down cleanly with `q` or `Ctrl+C`.

### Data directory

Default base directories by OS (falling back to `.g2pool` if unavailable):

- **Linux:** `$XDG_DATA_HOME/g2pool`, or `~/.local/share/g2pool`
- **macOS:** `~/Library/Application Support/org.G2Pool.G2Pool`
- **Windows:** `%LOCALAPPDATA%\G2Pool\G2Pool\data`

Override the base directory with `--data-dir /path/to/dir`. Global flags (`--network`, `--data-dir`, `--wallet-passphrase-file`) can appear before or after a subcommand; pass the same network and data directory to both the daemon and CLI commands.

```text
<data-dir>/
├── pool.json                  # Optional custom pool config (built-in Alpha if absent)
└── mainnet/                   # or testnet/
    ├── sharechain/            # G2Pool sharechain LMDB database and peer book
    ├── grin/
    │   ├── .api_secret        # Embedded Grin Owner API Basic Auth secret (mode 0600)
    │   └── chain_data/        # Embedded Grin blockchain database
    └── wallet/
        └── wallet_data/
            └── wallet.seed    # Encrypted wallet seed (Grin Wallet 5.5.1 format)
```

The sharechain database defaults to a 2 GiB budget and prunes old history automatically. Change it on restart with `--pool-database-gib 4`. The embedded Grin chain (`grin/chain_data/`) uses separate disk space outside that budget.

## 3. Connecting miners and ASICs

G2Pool's Stratum server listens on `0.0.0.0:3420` by default (`0.0.0.0:13420` on testnet). Because rewards pay directly into your node's embedded wallet, no pool account or Grin address is needed.

- Local miners (such as `grin-miner`) connect to `127.0.0.1:3420`.
- LAN ASICs and remote rigs connect to `<node-ip>:3420`.
- On a public server, bind Stratum to localhost (`--stratum-listen 127.0.0.1:3420`) or firewall the Stratum port so only your rigs can connect.

### Vardiff and rig names

Stratum automatically adjusts each connection's difficulty between 1 and the pool's share difficulty. Sub-pool (local) shares let smaller rigs report live hashrate smoothly between pool shares, while only proofs meeting the pool or Grin target enter the sharechain or blockchain.

Set your miner's Stratum `login` to a rig name (such as `rig1` or `g1-mini`). Connections with the same name group into one entry showing 5-minute and 15-minute graphs per second (GPS), difficulty, pool/local/stale/rejected shares, and time since the last accepted share. Offline rigs remain listed for 24 hours.

## 4. Payouts, backups, and withdrawals

### Payout expectations

- When the pool wins a Grin block, eligible contributors are paid directly as coinbase outputs. Grin coinbase outputs require **1,440 blocks** (~24 hours) to mature from **Immature** to **Spendable**.
- Small entitlements below one payout unit (~0.1174 GRIN) are rounded probabilistically using the Grin parent block hash so small miners receive fair long-run payouts. See [How G2Pool works](architecture.md#6-payout-window-uncles-and-fair-rounding) for details.
- If **Next payout** shows a forfeiture, one or more coupon rows could not pay (for example, all 12 backups in that row are currently unspent in Grin's UTXO set) and that row's value goes to the block finder until fresh coupons rotate in.

### Backing up and restoring your wallet

Your 24-word recovery phrase restores access to all mined GRIN. Sharechain and Grin chain data can be rebuilt from peers; back up the `wallet/` directory as well if you want to preserve saved transaction history or an in-progress withdrawal.

Print the 24-word phrase offline and store it safely:

```sh
g2pool wallet mnemonic
```

Restore into a fresh data directory:

```sh
g2pool wallet restore --data-dir /path/to/new-data
```

`wallet restore` prompts in a terminal or reads the phrase from stdin, writes `wallet.seed`, and scans the Grin chain on the next daemon startup. Do not run two active nodes from the same recovery phrase.

### Optional wallet passphrase

By default, `wallet.seed` is encrypted with an empty passphrase and the daemon logs a warning on startup. To protect the seed, place a strong passphrase in a private file (`chmod 600` on Unix) and pass `--wallet-passphrase-file /path/to/wallet.pass` whenever creating, restoring, starting the daemon, or exporting the mnemonic. Because `wallet.seed` uses the upstream `grin-wallet` format (100 PBKDF2 rounds), passphrase strength and file permissions matter.

### Withdrawing GRIN via Slatepack

Grin transfers are interactive and exchanged as copy-paste text blocks (`BEGINSLATEPACK...ENDSLATEPACK`).

**In the TUI (`Wallet` tab, key `3`):**

1. Press `w`, enter an amount in GRIN (or leave empty for max), and press `Enter` to preview amount, fee, and total debit. Press `Enter` again to create the Slatepack offer (or `Esc` to cancel).
2. Press `c` to copy the offer via OSC 52 clipboard or `v` to view it on screen, then pass it to your receiving wallet (for example `grin-wallet receive`).
3. Press `p`, paste the recipient's signed reply, and press `Ctrl+S` to finalize and broadcast.
4. Before finalization, press `x` (then `y`) to cancel an unsigned offer and unlock outputs.

**From the CLI while the daemon is running:**

```sh
g2pool wallet withdraw
```

Enter an amount (or leave empty for max), confirm the fee preview, copy the offer into your receiving wallet, and paste back the signed reply. Press `Ctrl+C` before submitting the reply to cancel an unsigned offer; run `g2pool wallet withdraw` again to resume an interrupted withdrawal.

## 5. Networking, external wallets, and custom pools

### Default ports

- **Stratum:** `3420` mainnet, `13420` testnet (`--stratum-listen`)
- **G2Pool P2P:** `3417` mainnet, `13417` testnet (`--pool-listen`)
- **Embedded Grin P2P:** `3418` mainnet, `13418` testnet (`--grin-listen`)

Nodes work behind NAT with no port forwarding (connecting outbound automatically). To accept inbound peers on a public host, forward TCP ports `3417` and `3418` (`13417` and `13418` on testnet).

Inbound G2Pool connections default to 128. Raise the cap on public nodes or seeds with `--pool-max-inbound 1000`, or pass `0` for outbound-only mode.

To listen on both IPv4 and IPv6, pass `--pool-listen` twice on the same port:

```sh
g2pool --pool-listen 0.0.0.0:3417 --pool-listen '[::]:3417'
```

Add extra bootstrap peers or DNS seeds with repeatable `--pool-seed` flags (defaults to port `3417` mainnet / `13417` testnet when omitted):

```sh
g2pool --pool-seed seed1.example.org --pool-seed seed2.example.org:4500
```

### Connecting an external Grin wallet

Expose the embedded Grin Foreign HTTP API with `--grin-api-listen` so `grin-wallet` or another client can use G2Pool's embedded Grin node:

```sh
g2pool --grin-api-listen 127.0.0.1:3413
```

Bind to loopback for local wallets and point the wallet at `http://127.0.0.1:3413`. `/v2/foreign` serves requests without authentication; `/v2/owner` stays protected by HTTP Basic Auth with username `grin` and the secret stored in `<data-dir>/<network>/grin/.api_secret` (edit or delete that file before restart to rotate it). When `--grin-api-listen` is omitted, the embedded API stays on an ephemeral loopback port with both endpoints secret-protected.

### Custom and private pools

By default, nodes join the built-in Alpha pool. To run a private pool, create a `pool.json` with a random 32-byte key (64 lowercase hex characters):

```json
{
  "name": "My Grin Pool",
  "key": "<64-hex-characters>",
  "bootstrap_peers": {
    "mainnet": ["seed1.example.org"],
    "testnet": ["testnet-seed.example.org"]
  }
}
```

Share that file across hosts and pass `--pool-file /path/to/pool.json` or place it at `<data-dir>/pool.json`. Peers share a sharechain when their pool key, Grin network, and consensus version match; names and bootstrap lists can differ. For private LANs, use explicit IP addresses in `bootstrap_peers`, since DNS seed lookups apply public-network address filters.

## 6. Headless monitoring and read-only HTTP API

Run `g2pool status` from any local shell to print live JSON covering Grin sync, peer counts, selected sharechain tip, mining readiness, per-worker Stratum stats, payout estimate, and wallet balance.

Logging defaults to `g2pool=info,warn`. Override with `RUST_LOG`, for example `RUST_LOG=g2pool=debug` or `RUST_LOG=g2pool::network=debug`.

### Read-only Pool API

Disabled by default. Enable with `--pool-api-listen`, for example:

```sh
g2pool --no-tui --pool-api-listen 127.0.0.1:3419
```

The server accepts `HTTP/1.1` and `HTTP/1.0` `GET`, `HEAD`, and `OPTIONS` requests (with `Access-Control-Allow-Origin: *`).

- `GET /v1/health`: sync state, recovery state, and Grin/pool peer counts.
- `GET /v1/pool`: pool identity, tip, share and Grin difficulties, estimated pool/network GPS, uncle rate, and average share interval.
- `GET /v1/window`: current payout window receipt counts and per-account allocations.
- `GET /v1/share/{work_id}`: details for a retained share (64-character hex ID).
- `GET /v1/block/{work_id}/payouts`: payout breakdown for a retained winning share.
- `GET /v1/grin/headers?from={h1}&to={h2}`: canonical Grin header hashes for an inclusive range of up to 2,000 heights.

`/v1/health`, `/v1/pool`, and `/v1/window` share a 2-second snapshot cache and return an `ETag` header (`If-None-Match` returns `304 Not Modified`, supporting `*`, comma-separated tags, and weak tags).

### Troubleshooting

- **Jobs pause mid-run:** Losing all Grin peers or falling back into Grin sync puts mining on hold until Grin reconnects and catches up. Check Grin sync and peer counts in the Pool tab or `g2pool status`.
- **Startup reports a missing wallet seed:** G2Pool refuses to generate a replacement seed when existing wallet or sharechain data is already bound to an account. Verify `--data-dir` and `--network`, or restore from your recovery phrase into a fresh data directory with `g2pool wallet restore`.
- **Repeated sharechain database budget warnings:** Increase the limit on restart with `--pool-database-gib`.
