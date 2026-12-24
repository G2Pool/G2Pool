<div align="center">
  <img src="g2pool.png" width="340" alt="G2Pool">

  <a href="https://github.com/G2Pool/G2Pool">G2Pool: P2Pool implementation for Grin</a>
</div>

## G2Pool

G2Pool is a non-custodial, peer-to-peer mining pool for Grin, inspired by [Monero P2Pool](https://github.com/SChernykh/p2pool).

Grin has no public addresses on-chain, so a pool cannot pay miners by listing addresses in a coinbase. Instead, every G2Pool miner pre-signs payout coupons in advance. When any miner finds a Grin block, the complete coinbase paying recent contributors is built directly into the block with no post-win coordination.

Each `g2pool` binary embeds a Grin node, a Grin wallet, the sharechain engine, and a local Stratum server.

## Quick start

Download a prebuilt binary from [GitHub Releases](https://github.com/G2Pool/G2Pool/releases), or build from source:

```sh
cargo install --path . --locked
```

Start a mainnet node (opens the terminal UI automatically in interactive terminals, or runs headless under `systemd` / `--no-tui`):

```sh
g2pool
```

Point your miners or LAN ASICs at the local Stratum server (no pool account or Grin address needed):

```text
<node-ip>:3420
```

Stratum binds to `0.0.0.0:3420` on mainnet (`13420` on testnet) by default. On a public server, bind to localhost (`--stratum-listen 127.0.0.1:3420`) or firewall port `3420` so only your own rigs can connect. Forward TCP `3417` (G2Pool P2P) and `3418` (embedded Grin P2P) if you want to accept inbound peers (`13417` and `13418` on testnet).

Inspect status, back up your 24-word wallet recovery phrase, or withdraw mature rewards via Slatepack:

```sh
g2pool status
g2pool wallet mnemonic
g2pool wallet withdraw
```

## Documentation

- [How G2Pool works](docs/architecture.md): sharechains, pre-signed Mimblewimble payout coupons, cancelling binding kernels, compact losing-share verification, uncles, fair rounding, fork choice, and node operation.
- [Operator and miner guide](docs/guide.md): installation, terminal UI, connecting miners and ASICs, wallet backups and Slatepack withdrawals, networking, custom pools, and the read-only HTTP API.
