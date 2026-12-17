# Operator and Miner Guide

This guide covers installing, running, mining into, backing up, and withdrawing from a G2Pool node. To learn how the protocol and cryptography work from the ground up, see [How G2Pool works](architecture.md).

## 1. Building and installing

G2Pool embeds a Grin node and Grin wallet inside one binary, so you do not need to run a separate `grin` or `grin-wallet` process.

You need a Rust toolchain and standard C build tools (`clang` or `gcc`, plus `cmake` for Grin's cryptography and database libraries).

Install G2Pool:

```sh
cargo install --path . --locked
```

## 2. Running G2Pool and using the TUI

Start on mainnet:

```sh
g2pool
```

G2Pool opens its interactive terminal UI automatically in a terminal and runs headless when there is no TTY (such as under `systemd`). Pass `--no-tui` to force headless mode in a terminal, or `--network testnet` to run on Grin testnet.

### What happens on first startup

When you start `g2pool` for the first time, it does four things automatically:

1. Creates a local Grin wallet inside its data directory to receive your share of winning blocks.
2. Starts the embedded Grin node and syncs the Grin blockchain.
3. Connects to the G2Pool peer network and prepares your initial payout coupon catalogue in the background.
4. Starts a local Stratum server so your mining software or ASICs can connect.

While the embedded Grin node is catching up on its first sync, Stratum stays paused so your miners do not waste hashpower on stale blocks. Jobs begin publishing automatically as soon as Grin finishes syncing.

### Navigating the terminal UI

The TUI refreshes every second and has four tabs:

- **Pool (`1`)** shows the current mining job and difficulty, connected Stratum worker summary, estimated graphs per second (GPS), share counts, estimated next payout, sharechain peers and tip, database usage, listen addresses, and embedded Grin sync status, head, and peers.
- **Workers (`2`)** shows a full table of all tracked Stratum rigs (online and recently offline) with 5-minute and 15-minute GPS, difficulty, pool/local/stale/rejected shares, and time since the last accepted share.
- **Wallet (`3`)** shows the verified height, wallet balances, tracked outputs, and the interactive Slatepack withdrawal panel.
- **Events (`4`)** tails recent node, mining, and wallet events in chronological order (scrolling up pauses auto-follow; `End` jumps back to the latest entry).

Any active warnings (such as low disk space or wallet errors) appear automatically in a yellow **Warnings** box at the bottom.

Keybindings:

- `Tab` / `Shift+Tab` or `1` through `4`: switch tabs
- Arrow keys, `PageUp`, `PageDown`, `Home`, `End`: scroll content
- `q` or `Ctrl+C`: shut down cleanly

### Data directory and storage

State lives under your OS local data directory by default (`~/.local/share/g2pool` on Linux, `~/Library/Application Support/org.G2Pool.G2Pool` on macOS, `%LOCALAPPDATA%\G2Pool\G2Pool\data` on Windows). Pass `--data-dir /path/to/dir` to override it; `--network`, `--data-dir`, and `--wallet-passphrase-file` work before or after any subcommand.

```text
<data-dir>/
├── pool.json                       # Optional custom pool config (built-in Alpha if absent)
└── mainnet/                        # or testnet/
    ├── node.lock                   # Single-process lock
    ├── g2pool.control              # Local CLI control endpoint file (mode 0600)
    ├── sharechain/                 # G2Pool sharechain database and peer book
    ├── grin/
    │   ├── .api_secret             # Embedded Grin Owner API secret (mode 0600)
    │   ├── .foreign_api_secret     # Embedded Grin Foreign API secret when --grin-api-listen is off
    │   └── chain_data/             # Embedded Grin chain database
    └── wallet/                     # Embedded Grin wallet seed and database
```

The sharechain database defaults to a 2 GiB budget and prunes expired history automatically. You can raise or lower it on restart with `--pool-database-gib 4`. The embedded Grin chain (`grin/chain_data/`) uses separate disk space outside that budget.

## 3. Connecting miners and ASICs

G2Pool's Stratum server listens on `127.0.0.1:3420` (mainnet) or `127.0.0.1:13420` (testnet) by default.

Because G2Pool pays directly into your node's embedded wallet, you **do not** need a pool account or a Grin address to mine. Credentials are optional.

- **Miner on the same machine** (such as `grin-miner`): point it at `127.0.0.1:3420`.
- **Miners on other machines** (such as ASICs on your LAN or rigs connecting to a remote server): bind Stratum to a specific IP (for example `192.168.1.50:3420`) or to all interfaces (`0.0.0.0:3420`):

```sh
g2pool --stratum-listen 0.0.0.0:3420
```

If you bind Stratum on a public server, firewall port `3420` (or `13420` on testnet) if you only want your own rigs to connect.

### Automatic difficulty and rig names

Stratum automatically adjusts each connection's difficulty from 1 up to the pool's miner difficulty. Local shares help small rigs report their hashrate between pool shares. A proof must meet the pool target to enter the sharechain or the Grin target to qualify as a Grin block.

Set your miner's Stratum `login` to a rig name such as `rig1` or `g1-mini`. Connections using the same name share one rig entry. The TUI's `Workers` tab and `g2pool status` show each rig's online or offline status, 5-minute and 15-minute GPS, share counts, and time since its last accepted share. Offline rigs remain visible for up to 24 hours.

## 4. Payouts, backups, and withdrawals

### What to expect from payouts

- **Discrete chunks (~0.1174 GRIN):** G2Pool divides each 60 GRIN block into 511 fixed units and uses unbiased randomized rounding. If your hashrate earns less than 1 unit per block, you will earn `0` on some winning blocks and ~0.1174 GRIN on others so your average payout matches your exact share of work over time.
- **24-hour coinbase maturity:** Every winning block pays directly into your embedded Grin wallet as coinbase outputs. Grin requires coinbase outputs to wait **1,440 blocks** (about 24 hours) before moving from **Immature** to **Spendable**.
- **Transaction fees and forfeitures:** If *your* node finds a Grin block, you receive your own pool share plus all Grin transaction fees in the block in one coinbase output. If `Next payout` on the `Pool` tab ever shows a forfeited amount, one of your coupon rows was exhausted or invalid and would go to the block finder until your node refreshes your catalogue.

### Backing up and restoring your wallet

**Only your 24-word recovery phrase holds your funds.** Both `grin/` and `sharechain/` are completely disposable and can always be resynced from the network.

Print your 24-word phrase offline and store it safely:

```sh
g2pool wallet mnemonic
```

Anyone with these 24 words can spend your GRIN. To restore the wallet into a fresh data directory:

```sh
g2pool wallet restore --data-dir /path/to/new-data
```

`wallet restore` prompts interactively in a terminal (or reads from `stdin`) and refuses to overwrite a directory that already has a wallet. Use only one active wallet per recovery phrase, and restore from the 24-word phrase into a fresh data directory instead of copying a stale wallet database.

### Optional wallet passphrase

By default, the embedded wallet uses an empty passphrase so a mining box can restart unattended (G2Pool logs a warning at startup). To encrypt the wallet seed, store your passphrase in a private `0600` file and pass `--wallet-passphrase-file /path/to/wallet.pass` when starting the daemon or running wallet commands. Once a wallet is created with a passphrase, reopening it requires that same passphrase.

### Withdrawing GRIN via Slatepack

Grin transfers are interactive and exchanged as copy-paste text blocks called **Slatepacks** (`BEGINSLATEPACK...ENDSLATEPACK`).

**From the Wallet tab (`3`) in the TUI**

1. Press `w`, enter the amount in GRIN (excluding transaction fee), and press `Enter` to build the Slatepack offer.
2. Press `c` to copy the offer to your clipboard (if your terminal supports OSC 52) or `v` to view it on screen, then paste it into your receiving Grin wallet (for example `grin-wallet receive`).
3. Press `p`, paste the recipient's signed Slatepack reply, and press `Ctrl+S` to finalize and broadcast.
4. Before finalization, press `x` to cancel an unsigned offer and unlock your outputs. If a withdrawal is interrupted, press `r` to resume it.

**From the CLI (while the daemon is running):**

```sh
g2pool wallet withdraw
```

Follow the prompts to copy the offer into your receiving wallet and paste back the signed reply. Press `Ctrl+C` before pasting a reply to cancel and unlock your outputs, or re-run `g2pool wallet withdraw` to resume if interrupted.

## 5. Networking and custom pools

### Ports and NAT

G2Pool participates in two peer-to-peer networks:

- **G2Pool P2P** (`3417` mainnet, `13417` testnet) carries sharechain sync, share propagation, and peer discovery.
- **Embedded Grin P2P** (`3418` mainnet, `13418` testnet) carries Grin headers, blocks, and transactions.

You can mine behind a home router without opening any ports (your node connects outbound automatically). If you have a public IP or want to help strengthen the network by accepting inbound peers, forward TCP ports `3417` and `3418` (or `13417` and `13418` on testnet).

To listen on both IPv4 and IPv6, pass `--pool-listen` twice on the same port:

```sh
g2pool --pool-listen 0.0.0.0:3417 --pool-listen '[::]:3417'
```

To add extra bootstrap peers (`IP:port` or `hostname:port`), pass repeatable `--pool-seed` flags:

```sh
g2pool --pool-seed seed1.example.org:3417
```

### Connecting an external Grin wallet

Enable the embedded Grin Foreign HTTP API with `--grin-api-listen` to use it as the node for `grin-wallet` or another Grin Foreign API client. For a wallet on the same machine, run these commands in separate terminals.

```sh
g2pool --grin-api-listen 127.0.0.1:3413
grin-wallet -r http://127.0.0.1:3413 info
```

The configured port must be nonzero and distinct from the Stratum, G2Pool P2P, Grin P2P, and any configured pool API ports. With `--grin-api-listen` enabled, `/v2/foreign` accepts requests without a secret. `/v2/owner` requires HTTP Basic Auth with the username `grin` and the persistent secret in `<data-dir>/<network>/grin/.api_secret` as the password. G2Pool creates the file with private permissions on first startup. To rotate the secret, edit or delete the file before restarting G2Pool. Omit the flag to keep the embedded API on an automatically assigned loopback port with both endpoints secret-protected.

### Private or custom pools

By default, every node joins G2Pool's built-in Alpha pool. To run a private pool among your own rigs or test on testnet with friends, create a shared `pool.json` with a random 32-byte key (64 hex characters):

```json
{
  "name": "My Grin Pool",
  "key": "<64-hex-characters>",
  "bootstrap_peers": {
    "mainnet": ["seed1.example.org:3417"],
    "testnet": ["testnet-seed.example.org:13417"]
  }
}
```

Copy that file to every host in your custom pool and start each node with `--pool-file /path/to/pool.json` (or place it at `<data-dir>/pool.json`). Nodes must use the same pool key, Grin network, and G2Pool consensus version to form one sharechain; pool names and bootstrap peer lists do not affect sharechain identity. Add `--pool-seed <host:port>` if you did not list bootstrap peers in the file.

## 6. Headless status and troubleshooting

When running headless, run `g2pool status` from any local shell to print live JSON covering the embedded Grin sync state, peer counts, selected sharechain tip, mining job readiness, per-worker Stratum stats, payout estimate, and wallet balance.

Logging defaults to `g2pool=info,warn`. Override verbosity with `RUST_LOG=g2pool=debug` for all G2Pool diagnostics or `RUST_LOG=g2pool::network=debug` for network diagnostics.

### Read-only pool API

The read-only HTTP JSON API is disabled by default. Run `g2pool --no-tui --pool-api-listen 127.0.0.1:3419` to enable it on localhost. The port must be nonzero and distinct from the Stratum, G2Pool P2P, Grin P2P, and any configured Grin HTTP API ports.

The API accepts `GET` and `HEAD`. `/v1/health` reports sync and peer status. `/v1/pool` reports the pool tip, Grin head, and work estimates. `/v1/window` shows payout window allocations. `/v1/share/{work_id}` looks up a retained share. `/v1/block/{work_id}/payouts` shows the available payout breakdown for a winning share. `/v1/grin/headers?from={h1}&to={h2}` returns canonical header hashes for an inclusive range of up to 2,000 heights.

### Common situations

- **Mining waits after startup:** The embedded Grin node is still catching up (`Pool` tab or `node.native_sync_status`). Stratum begins serving jobs automatically once Grin reaches `"Synchronized"`.
- **Jobs pause mid-run:** If all Grin P2P peers disconnect while your header chain is ahead of your block chain, Stratum pauses new jobs so your rigs do not mine on a stale head until Grin peers reconnect.
- **Startup refuses to replace a missing wallet seed:** If `sharechain/` already belongs to a wallet account but `wallet/` is missing its seed, G2Pool exits instead of silently creating a new wallet. Restore your 24-word phrase with `g2pool wallet restore` or verify `--data-dir`.
- **Low disk space or database budget warnings:** Check free disk space or raise `--pool-database-gib` if your node routinely hits its sharechain database cap.
