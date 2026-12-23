# Operator and Miner Guide

This guide covers installing, running, mining into, backing up, and withdrawing from a G2Pool node. To learn how the protocol and cryptography work from the ground up, see [How G2Pool works](architecture.md).

## 1. Building and installing

G2Pool embeds a Grin node and Grin wallet inside one binary, so you do not need to run a separate `grin` or `grin-wallet` process.

You need a Rust toolchain and C build tools such as `clang` or `gcc`, along with `cmake` and `pkg-config`. The Linux CI build also installs `libssl-dev`.

Install G2Pool and check the installed version.

```sh
cargo install --path . --locked
g2pool --version
```

## 2. Running G2Pool and using the TUI

Start on mainnet:

```sh
g2pool
```

G2Pool opens its interactive terminal UI when both standard input and standard output are terminals. It runs headless under services such as `systemd`. Pass `--no-tui` to force headless mode in a terminal. Pass `--network testnet` to run on Grin testnet.

### What happens on first startup

On first startup, G2Pool sets up these components automatically.

1. Creates a local Grin wallet inside its data directory to receive your share of winning blocks.
2. Starts the embedded Grin node and syncs the Grin blockchain.
3. Connects to the G2Pool peer network and prepares your initial payout coupon catalogue in the background.
4. Starts a local Stratum server so your mining software or ASICs can connect.

Stratum starts listening during startup. Work becomes available once Grin has synchronized and G2Pool has prepared a current job.

### Navigating the terminal UI

The TUI refreshes every second and has four tabs:

- **Pool (`1`)** shows the current mining job and difficulty, connected Stratum worker summary, estimated graphs per second (GPS), share counts, estimated next payout, sharechain peers and tip, database usage, listen addresses, and embedded Grin sync status, head, and peers.
- **Workers (`2`)** shows a full table of all tracked Stratum rigs (online and recently offline) with 5-minute and 15-minute GPS, difficulty, pool/local/stale/rejected shares, and time since the last accepted share.
- **Wallet (`3`)** shows the verified height, wallet balances, tracked outputs, and the interactive Slatepack withdrawal panel.
- **Events (`4`)** tails recent node, mining, and wallet events in chronological order. Scrolling up pauses auto-follow. `End` returns to the latest entry.

Any active warnings (such as low disk space or wallet errors) appear automatically in a yellow **Warnings** box at the bottom.

- Switch tabs with `Tab`, `Shift+Tab`, or the keys `1` through `4`.
- Scroll content with the arrow keys, `PageUp`, `PageDown`, `Home`, or `End`.
- Shut down with `q` or `Ctrl+C`.

### Data directory and storage

On Linux, the base directory is `$XDG_DATA_HOME/g2pool` when `XDG_DATA_HOME` is set to an absolute path, and `~/.local/share/g2pool` otherwise. On macOS it is `~/Library/Application Support/org.G2Pool.G2Pool`. On Windows it is `%LOCALAPPDATA%\G2Pool\G2Pool\data`. G2Pool falls back to `.g2pool` if it cannot locate the OS data directory.

Pass `--data-dir /path/to/dir` to set the base directory. `--network`, `--data-dir`, and `--wallet-passphrase-file` can appear before or after a subcommand. Use the same network and base directory for the daemon and local CLI commands.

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
    └── wallet/
        ├── wallet_data/            # Grin wallet database and saved transactions
        │   └── wallet.seed         # Encrypted seed in Grin Wallet 5.5.1 format
        └── intent.json             # Present during a pending withdrawal
```

The sharechain database defaults to a 2 GiB budget and prunes expired history automatically. You can raise or lower it on restart with `--pool-database-gib 4`. The embedded Grin chain (`grin/chain_data/`) uses separate disk space outside that budget.

## 3. Connecting miners and ASICs

G2Pool's Stratum server listens on all IPv4 interfaces by default, at `0.0.0.0:3420` on mainnet and `0.0.0.0:13420` on testnet.

Because G2Pool pays directly into your node's embedded wallet, you **do not** need a pool account or a Grin address to mine. Credentials are optional.

- Point a miner on the same machine, such as `grin-miner`, at `127.0.0.1:3420`.
- Cuckatoo32 ASICs and other miners on your LAN can connect directly to `<node-ip>:3420`. Use port `13420` on testnet.

On a public server, use `--stratum-listen 127.0.0.1:3420` for local miners or firewall port `3420` to allow only your rigs to connect. Use port `13420` on testnet.

### Automatic difficulty and rig names

Stratum automatically adjusts each connection's difficulty from 1 up to the pool's miner difficulty. Local shares help small rigs report their hashrate between pool shares. A proof must meet the pool target to enter the sharechain or the Grin target to qualify as a Grin block.

Set your miner's Stratum `login` to a rig name such as `rig1` or `g1-mini`. Connections using the same name share one rig entry. The TUI's `Workers` tab and `g2pool status` show each rig's online or offline status, 5-minute and 15-minute GPS, share counts, and time since its last accepted share. Offline rigs remain visible for up to 24 hours.

## 4. Payouts, backups, and withdrawals

### What to expect from payouts

- G2Pool divides the 60 GRIN subsidy, after reserving a small finder amount, into 511 units of about 0.1174 GRIN. Deterministic rounding based on the Grin parent hash gives miners with fractional entitlements a chance to earn whole units.
- A winning block pays eligible contributors directly as coinbase outputs. Grin requires coinbase outputs to wait **1,440 blocks**, about 24 hours, before moving from **Immature** to **Spendable**.
- If your node finds a Grin block, its finder output includes its own pool allocation, fees from the included Grin transactions, and any forfeited units. A forfeiture shown under **Next payout** means some of your estimated allocation would go to the finder because the corresponding coupon row could not pay.

### Backing up and restoring your wallet

Back up your 24-word recovery phrase. It restores the keys to your Grin outputs. Grin and sharechain state can be rebuilt from peers, subject to available history. Keep the `wallet/` directory if you need to preserve pending Slatepack withdrawals and saved transaction records.

Print your 24-word phrase offline and store it safely.

```sh
g2pool wallet mnemonic
```

Anyone with these 24 words can spend your GRIN. Restore the wallet into a fresh data directory with this command.

```sh
g2pool wallet restore --data-dir /path/to/new-data
```

`wallet restore` prompts in a terminal or reads from standard input. It saves the seed in a new wallet directory. On the first daemon start with that seed, G2Pool creates the wallet database and scans the Grin chain for outputs. Use only one active wallet per recovery phrase.

### Optional wallet passphrase

The wallet seed is stored in an encrypted file. Without a supplied passphrase, it uses an empty passphrase and the daemon logs a warning. To protect the seed with a passphrase, store it in a private file (`0600` on Unix) and pass `--wallet-passphrase-file /path/to/wallet.pass` when creating, restoring, opening, or exporting the wallet mnemonic. The file must contain a nonempty UTF-8 passphrase after trailing line endings are removed. Reopening the wallet requires the passphrase used when it was created or restored.

`wallet.seed` uses the upstream `grin-wallet` encryption format with 100 PBKDF2 rounds, so a strong passphrase and `0600` file permissions matter.

### Withdrawing GRIN via Slatepack

Grin transfers are interactive and exchanged as copy-paste text blocks called **Slatepacks** (`BEGINSLATEPACK...ENDSLATEPACK`).

**From the Wallet tab (`3`) in the TUI**

1. Press `w`, enter an amount in GRIN (or leave it empty for max), and press `Enter` to preview the amount, transaction fee, and total debit. Press `Enter` again to create the Slatepack offer (or `Esc` to cancel).
2. Press `c` to copy the offer to your clipboard (if your terminal supports OSC 52) or `v` to view it on screen, then paste it into your receiving Grin wallet (for example `grin-wallet receive`).
3. Press `p`, paste the recipient's signed Slatepack reply, and press `Ctrl+S` to finalize and broadcast.
4. Before finalization, press `x` to cancel an unsigned offer and unlock your outputs. Any pending withdrawal is shown automatically when you reopen the Wallet tab.

**From the CLI while the daemon is running**

```sh
g2pool wallet withdraw
```

Enter an amount in GRIN (or leave it empty for max) to preview the amount, transaction fee, and total debit, then confirm to create the Slatepack offer. Copy the offer into your receiving wallet and paste back the signed reply. Press `Ctrl+C` before submitting the reply to cancel an unsigned offer and unlock its outputs. Run `g2pool wallet withdraw` again to resume after an interruption.

## 5. Networking and custom pools

### Ports and NAT

G2Pool participates in two peer-to-peer networks:

- **G2Pool P2P** (`3417` mainnet, `13417` testnet) carries sharechain sync, share propagation, and peer discovery.
- **Embedded Grin P2P** (`3418` mainnet, `13418` testnet) carries Grin headers, blocks, and transactions.

You can mine behind a home router without opening any ports (your node connects outbound automatically). If you have a public IP or want to help strengthen the network by accepting inbound peers, forward TCP ports `3417` and `3418` (or `13417` and `13418` on testnet).

The inbound limit defaults to 128 connections, and you can raise it on public nodes or seeds with `--pool-max-inbound 1000` or set it to `0` for outbound-only operation.

To listen on both IPv4 and IPv6, pass `--pool-listen` twice on the same port:

```sh
g2pool --pool-listen 0.0.0.0:3417 --pool-listen '[::]:3417'
```

Use `--pool-seed` to add a bootstrap peer by hostname or IP address. The default port is `3417` on mainnet and `13417` on testnet. Append `:port` to override it, and enclose IPv6 addresses in brackets when specifying a port. Pass `--pool-seed` once per peer.

```sh
g2pool --pool-seed seed1.example.org --pool-seed seed2.example.org:4500
```

### Connecting an external Grin wallet

Enable the embedded Grin Foreign HTTP API with `--grin-api-listen` to use it as the node for `grin-wallet` or another Grin Foreign API client. For a wallet on the same machine, bind the API to loopback and configure the wallet to use `http://127.0.0.1:3413` as its node URL.

```sh
g2pool --grin-api-listen 127.0.0.1:3413
```

The configured port must be nonzero and distinct from the Stratum, G2Pool P2P, Grin P2P, and any configured pool API ports. With `--grin-api-listen` enabled, `/v2/foreign` accepts requests without a secret. `/v2/owner` requires HTTP Basic Auth with the username `grin` and the persistent secret in `<data-dir>/<network>/grin/.api_secret` as the password. G2Pool creates the file with private permissions on first startup. To rotate the secret, edit or delete the file before restarting G2Pool. Omit the flag to keep the embedded API on an automatically assigned loopback port with both endpoints secret-protected.

### Private or custom pools

By default, every node joins G2Pool's built-in Alpha pool. To run a private pool among your own rigs or test on testnet with friends, create a shared `pool.json` with a random 32-byte key (64 hex characters):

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

Copy that file to every host in your custom pool. Start each node with `--pool-file /path/to/pool.json`, or place the file at `<data-dir>/pool.json`. Nodes on a sharechain use the same pool key, Grin network, and G2Pool consensus version. The pool name and bootstrap peer list can differ. Use explicit IP addresses for bootstrap peers on a private network. DNS seed results are subject to G2Pool's peer-discovery address filters.

## 6. Headless status and troubleshooting

When running headless, run `g2pool status` from any local shell to print live JSON covering the embedded Grin sync state, peer counts, selected sharechain tip, mining job readiness, per-worker Stratum stats, payout estimate, and wallet balance.

Logging defaults to `g2pool=info,warn`. Override verbosity with `RUST_LOG=g2pool=debug` for all G2Pool diagnostics or `RUST_LOG=g2pool::network=debug` for network diagnostics.

### Read-only pool API

The read-only HTTP JSON API is disabled by default. Run `g2pool --no-tui --pool-api-listen 127.0.0.1:3419` to enable it on localhost. The port must be nonzero and distinct from the Stratum, G2Pool P2P, Grin P2P, and any configured Grin HTTP API ports.

The API accepts HTTP/1.1 `GET` and `HEAD` with paths beginning with `/`. `/v1/health` reports sync and peer status. `/v1/pool` reports the pool tip, Grin head, and work estimates. `/v1/window` shows payout window allocations. These three routes share a two-second cache that refreshes on request. Send the exact response `ETag` in `If-None-Match` to receive `304 Not Modified` when the response is unchanged.

`/v1/share/{work_id}` looks up a retained share. `/v1/block/{work_id}/payouts` shows the available payout breakdown for a winning share. `/v1/grin/headers?from={h1}&to={h2}` returns canonical header hashes for an inclusive range of up to 2,000 heights.

### Common situations

- When mining waits after startup, check Grin sync in the Pool tab or under `result.value.node.native_sync_status` in `g2pool status`. Stratum publishes work once the node can build a job on the synchronized head.
- If jobs pause mid-run, check Grin peer connectivity and sync. Losing all Grin peers or entering Grin sync puts mining on hold until Grin reconnects and catches up.
- If startup reports a missing wallet seed, verify `--data-dir` and `--network`. G2Pool refuses to replace missing seeds in existing wallet data or sharechain data already bound to an account. Use `g2pool wallet restore` with a fresh wallet directory to restore from the recovery phrase.
- For disk warnings, check available space. For repeated sharechain budget warnings, set `--pool-database-gib` on restart to raise the database limit.
