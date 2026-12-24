# How G2Pool Works

This document explains how G2Pool shares mining rewards without a central operator, how it verifies shares on top of unmodified Grin consensus, and how a node runs.

## 1. Why peer-to-peer pools exist

Solo mining Grin has high variance. A small miner can wait months between winning blocks.

Centralized pools smooth out variance by crediting lower-difficulty proofs of work (shares) and paying out proportionally when the pool finds a block. The cost is trust: an operator picks block templates, holds unpaid balances, charges fees, and can freeze or lose funds.

A peer-to-peer pool (pioneered by Bitcoin and Monero P2Pool) removes the operator. Miners run nodes that link shares into a shared chain called a **sharechain**, targeting one share every **10 seconds** at a lower difficulty than Grin.

Each share commits to a Grin block candidate anchored to a recent Grin block:

- A **losing share** meets pool difficulty but not Grin difficulty. It enters the sharechain as cryptographic proof of work.
- A **winning share** also meets Grin difficulty. Nodes validate the full Grin block through the embedded Grin node and broadcast it to the Grin network.
- Every candidate's coinbase pays recent sharechain contributors using deterministic rules that every peer checks independently.

![Sharechain riding on top of the Grin blockchain, showing losing shares, an included uncle, and a winning Grin block](images/sharechain-and-uncles.png)

No operator holds funds, there is no minimum payout threshold, and rewards arrive directly from the Grin blockchain.

## 2. Why Grin breaks standard P2Pool

In Bitcoin or Monero P2Pool, paying another miner in a winning block is straightforward: Bob publishes an address, and Alice writes a coinbase output to Bob's address when she builds a block template.

Grin uses **Mimblewimble**, where that is impossible:

- There are no public on-chain addresses, and amounts are hidden.
- Every output is a Pedersen commitment `C = r*G + v*H`, where `v` is the amount and `r` is a secret blinding factor known only to the recipient.
- Every output needs a **Bulletproof rangeproof** built with `r`, and every coinbase output needs a **coinbase kernel** signed with `r`.

Because Alice does not know Bob's secret `r`, Alice cannot construct a valid coinbase output paying Bob. Normal Grin transfers solve this interactively between sender and receiver, which is impractical across dozens of miners in the moment a block is found.

## 3. Pre-signed binary payout coupons

Since Alice cannot build Bob's coinbase output at block time, Bob builds and signs his own coinbase outputs **in advance** and publishes them to the sharechain.

Bob does not know the exact amount he will earn in a future block, so G2Pool uses **binary denominations**, like cash bills:

1. **511 payout units:** G2Pool divides Grin's 60 GRIN block subsidy (minus a 1-nanogrin finder floor) into **511 units** (about 0.1174 GRIN each). Even a worst-case multi-miner payout stays within Grin's block weight and compact relay limits.
2. **9 power-of-two rows:** Each miner pre-signs **9 denominations** for `1, 2, 4, 8, 16, 32, 64, 128`, and `256` units. Any allocation from 1 to 511 units decomposes uniquely into at most 9 coupons, one per set bit.
3. **12 backups per row:** Grin forbids duplicate unspent commitments in the live UTXO set. If the pool wins multiple blocks while a catalogue is active, the same coupon cannot be reused. Each row therefore carries **12 independent copies** (108 pre-signed coupons per catalogue).

![Binary payout coupon matrix and winning block coinbase assembly](images/coupon-catalogue.png)

In the diagram above, Bob earned **53 units** (`32 + 16 + 4 + 1`). When Alice builds a block template, she inspects rows `5`, `4`, `2`, and `0` of Bob's published catalogue. In each row she scans slots `0` through `11` in order, skips any commitment already present in Grin's UTXO set, and inserts the first unused coupon into the coinbase. If Alice's candidate wins, Bob's wallet scans the Grin chain and recognizes his payouts automatically.

### Verifying a coupon's hidden amount

Coinbase outputs spend no inputs, so a valid Grin coinbase kernel carries an excess equal to the blinding factor alone: `E = r*G`. Every peer knows the public face value `v` for a given row and checks a single curve equation without learning Bob's secret `r`:

```text
C == E + v*H
```

Together with the Bulletproof rangeproof, the kernel's Schnorr signature under `E`, and an authorization signed by `E` binding the coupon to Bob's pool account key, the pool ID, and the catalogue epoch, peers verify that the coupon is a valid Grin coinbase output for the exact amount `v`.

### Catalogue lifetime and forfeitures

Grin requires **1,440 blocks** (~24 hours) of coinbase maturity before a coinbase output can be spent. G2Pool splits that window cleanly: a share may reference a catalogue up to **360 Grin blocks** after its epoch, and the payout window only considers shares less than **1,080 Grin blocks** old (`360 + 1,080 = 1,440`). That ensures a coupon created at the start of an epoch cannot mature and be spent before shares referencing it leave the payout window.

Any coupon already unspent at the contributing share's Grin anchor is ineligible. If a required row is exhausted or its selected coupon fails validation, that row's value is forfeited to the block finder. The finder receives a single fresh coinbase output combining its own payout allocation, transaction fees, any forfeited units, and the subsidy remainder.

## 4. Binding sharechain data to an unmodified Grin block

Grin block headers have no `OP_RETURN` or extra-nonce field for pool metadata. Still, a share's proof of work must commit to the pool ID, parent Grin block, parent share, uncles, share difficulty, coupon catalogue, finder reward, and mempool selection so proof of work cannot be replayed across branches or pools.

G2Pool commits to this data with a pair of cancelling **coinbase binding kernels**, requiring zero changes to Grin consensus:

1. The miner hashes all share metadata into a `Job` and signs it with their pool account key.
2. From that signed job, G2Pool deterministically derives a public scalar `b` and builds two zero-value coinbase kernels with opposite excesses, `E1 = +b*G` and `E2 = -b*G`. Because `+b*G + (-b*G) = 0`, the pair cancels out in Mimblewimble's balance equation, adds no UTXOs, touches no wallet keys, and leaves Grin's cumulative kernel offset unchanged.
3. Grin sorts block kernels by hash. Every coupon, finder, and `E2` kernel must start with a hash byte of at least `0x01`, and the miner varies a public nonce in `E1`'s signature so `E1` sorts strictly first among all kernels in the block. If mempool transactions contain rare low-hash kernels that block sorting, transaction selection excludes them (falling back to an empty transaction set if needed).
4. Each share includes a compact Merkle proof showing `E1` at the first appended kernel position under the Grin header's `kernel_root`. The proof of work seals the Grin header, which seals `E1`, which seals the signed job.

## 5. Verifying losing shares without mempool bodies

A Grin block candidate can include ordinary mempool transactions alongside pool coinbase outputs. Downloading full transaction bodies for every 10-second losing share would waste bandwidth and storage whenever the mempool is busy.

G2Pool relies on Grin's append-only **Prunable Merkle Mountain Ranges (PMMRs)**:

- Every node already holds the parent Grin block's PMMR peaks inside its embedded Grin chain. A child block appends its sorted outputs, rangeproofs, and kernels onto those peaks.
- A **losing share** carries a compact **reward-append proof** containing the 32-byte hashes of ordinary outputs and rangeproofs, the sorted positions of the pool's coinbase outputs, the ordinary transaction kernels (so peers can check kernel features and sum transaction fees), and the block's UTXO bitmap root.
- Peers reconstruct the expected pool payouts and both binding kernels, append them alongside the proof's hidden output hashes and transaction kernels onto the parent Grin block's PMMR peaks, and verify `output_root`, `range_proof_root`, `kernel_root`, and the finder's fee-adjusted reward without ever downloading transaction bodies.
- A **winning share** goes further: peers fetch the committed transaction body, verify the cumulative kernel offset, assemble the full Grin block, confirm it reproduces the append proof, validate it through stock Grin consensus, and relay it to Grin peers.

## 6. Payout window, uncles, and fair rounding

### Rolling payout window

To compute payouts for a new candidate, every node walks backward along the sharechain, visiting each primary share followed by its included uncles. The current candidate's assigned work (capped at Grin's network difficulty) is reserved first, so a new miner can earn credit on its first share. The historical walk stops at the earliest of three bounds:

- **2,047 historical share positions** (leaving 1 position for the current candidate).
- Cumulative work reaching **twice Grin's current network difficulty** (including the candidate's reserved work, with partial credit on the boundary share).
- A primary share anchored **1,080 or more Grin blocks** (~18 hours) behind the current Grin head.

### Uncles and anti-sniping weights

With a 10-second share interval across the internet, two miners regularly find shares at nearly the same time. Without uncles, the slightly slower share would be orphaned and earn nothing, penalizing higher-latency miners.

Each share may reference up to **8 uncle shares** (competing siblings of its last 8 primary ancestors). For credited work `w`:

- A **primary share** earns weight `20w` for its miner (100%).
- An **included uncle** earns `16w` for the uncle's miner (80%) and `1w` for the primary miner who included it (5%).

The remaining `3w` (15%) is omitted from the uncle's weight, which proportionally benefits the whole window. Keeping the includer bonus at 5% while the uncle penalty stays at 20% preserves latency protection and gives honest nodes a free incentive to include uncles, while making deliberate uncle-sniping a 4:1 losing bet for any miner trying to race and demote a rival's fresh tip.

### Fair rounding for small miners

Because the block subsidy is split into 511 discrete units (~0.1174 GRIN each), a small miner may earn a fractional share of a unit, such as 0.3 units. Rounding down would starve small miners indefinitely.

G2Pool orders contributors by account key and shifts the rounding grid by a deterministic offset derived from the parent Grin block hash. All 511 units are allocated before forfeitures, and a miner owed 0.3 units receives 1 unit on roughly 30% of winning blocks.

## 7. Fork choice and difficulty retargeting

### Bounded-history fork choice

Scoring branches all the way back to genesis would prevent pruning and slow down new nodes joining a running pool. G2Pool scores retained branch contributions anchored within the most recent **64 Grin blocks** (~1 hour). A contribution anchored `offset` blocks above the oldest height in that window adds `difficulty * min(offset + 1, 16)` to its branch score.

![Plateau+Taper fork-choice weight curve over the 64-block scoring horizon](images/fork-choice-curve.png)

The newest 49 Grin heights carry equal weight (preventing withholding bonuses), while the oldest 15 heights taper linearly down to 1 (preventing sudden cliff flips as old anchors age out). Common verified prefixes cancel out when comparing two forks, and exact work ties keep the incumbent (local first-seen) so miners cannot grind share IDs to win ties.

### Difficulty retargeting and idle recovery

To maintain a 10-second share interval, G2Pool estimates the pool's work rate from up to **720 recent receipts** (about 2 hours), including uncles. Elapsed time is measured between approximately the 10th and 90th percentiles of primary share timestamps (reducing sensitivity to skewed clocks) against cumulative work over the corresponding spine span.

An empty pool starts at `ceil(grin_difficulty / 4096)`, floored at Grin's graph weight. Partial windows and restarts blend measured work with an 18-share prior toward the starting target so difficulty converges smoothly without wild early swings. If the pool goes idle for 6 or more Grin blocks, the previous tip's share difficulty halves once for every full 6-block idle interval (down to the graph-weight floor) to form the new starting target.

## 8. How a node runs

A single `g2pool` binary runs four components together:

- **Embedded Grin node:** Syncs headers, blocks, and mempool transactions, provides PMMR peaks and UTXO lookups for share validation, and broadcasts winning blocks directly.
- **Embedded Grin wallet:** One 24-word seed derives both the Grin wallet keys and the G2Pool account key. The wallet maintains its 108-coupon catalogue, replaces used slots as blocks land, renews catalogues as epochs age, and scans the local Grin chain for payouts and reorgs.
- **Sharechain engine and P2P network:** Each pool's `pool_id` is derived from its consensus version, pool key, and Grin genesis hash, and verified during every peer handshake so incompatible pools or networks never mix. Peers gossip tips, fetch missing shares and catalogues on demand, and persist verified state in a local LMDB database (2 GiB default budget) with automatic garbage collection.
- **Stratum server and interfaces:** Publishes mining jobs once Grin is synced and sharechain selection is ready, updates jobs immediately on new Grin blocks or reorgs, and exposes an interactive TUI, local CLI control commands, and an optional read-only HTTP JSON API.

See the [operator and miner guide](guide.md) for installation, configuration, and day-to-day operation.
