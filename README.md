<div align="center">
    <img src="g2pool.png" width="340" alt="G2Pool">

  <a href="https://github.com/G2Pool/G2Pool">G2Pool: P2Pool implementation for Grin</a>
</div>

## G2Pool

G2Pool is a non-custodial, peer-to-peer mining pool for Grin, heavily inspired by [Monero P2Pool](https://github.com/SChernykh/p2pool).

Unlike Monero P2Pool, Grin cannot pay contributors through a simple address list. Every G2Pool miner pre-signs payout coupons in advance so that when any miner finds a Grin block, the complete coinbase payout construction is already part of the block with no payout coordination after the win.

Each G2Pool node embeds a Grin node and Grin wallet in one binary.

## How to use

Install:

```sh
cargo install --path . --locked
```

Start on mainnet:

```sh
g2pool
```

Point your miners or LAN ASICs at the Stratum listener (no pool account or Grin address required; listens on `0.0.0.0:3420` mainnet and `0.0.0.0:13420` testnet by default):

```text
<node-ip>:3420
```

On a public server, bind to localhost (`--stratum-listen 127.0.0.1:3420`) or firewall port `3420` so only your own rigs can connect.

G2Pool peers listen on `3417` for mainnet and `13417` for testnet by default (embedded Grin P2P uses `3418` / `13418`). Forward `3417` and `3418` if you want to accept inbound peers.

Check status, back up your 24-word wallet recovery phrase, or withdraw mature rewards via Slatepack:

```sh
g2pool status
g2pool wallet mnemonic
g2pool wallet withdraw
```

## Documentation

- [How G2Pool works](docs/architecture.md): an end-to-end walkthrough of sharechains, Mimblewimble payout coupons, binding kernels, compact losing-share verification, uncles, fair rounding, fork choice, and how a node runs.
- [Operator and miner guide](docs/guide.md): installation, using the terminal UI, connecting miners and ASICs, understanding payouts, wallet backups and Slatepack withdrawals, networking, and custom pools.
