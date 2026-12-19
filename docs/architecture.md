# How G2Pool Works

This guide describes how G2Pool shares mining rewards, verifies shares, and runs a node.

## 1. Why mining pools exist, and why centralized pools are a tradeoff

Mining Grin solo is like buying lottery tickets. Even if your hardware runs around the clock, a small miner can wait months between winning blocks.

Traditional mining pools smooth out that variance. Everyone points their hardware at a pool operator's server, submits lower-difficulty proofs of work (called **shares**) to prove they are working, and gets paid proportionally whenever the pool finds a Grin block.

The tradeoff is trust and centralization. A traditional pool operator chooses which transactions go into blocks, holds miners' unpaid balances until a payout threshold is reached, charges fees, and can freeze accounts or disappear.

## 2. How a peer-to-peer mining pool works

A peer-to-peer mining pool (pioneered by Bitcoin and Monero P2Pool) removes the central operator completely.

Each miner runs a node that links its shares into a shared chain called a **sharechain**. G2Pool targets one share every **10 seconds**, with a lower difficulty than Grin.

Each share commits to a Grin block candidate anchored to a Grin block.

- Most of the time, a share meets the pool's easier difficulty but not Grin's full network difficulty. That **losing share** is still valuable: it enters the sharechain as cryptographic proof that its miner did real work.
- A share that also meets Grin's difficulty can become a **winning block**. G2Pool validates the full block through the embedded Grin node before relaying it.
- The candidate's coinbase pays contributors from the recent sharechain window. Peers use the same deterministic settlement rules to check the payouts.

![Sharechain riding on top of the Grin blockchain, showing losing shares, an included uncle, and a winning Grin block](images/sharechain-and-uncles.png)

No operator ever holds funds, there is no minimum payout threshold, and miners receive rewards directly from the Grin blockchain itself.

## 3. Why Grin breaks standard P2Pool

In Bitcoin or Monero P2Pool, paying another miner inside a winning block is straightforward. Bob publishes a public address, and whenever Alice builds a block template she simply writes "pay 3 coins to Bob's address" into the coinbase.

Grin is built on **Mimblewimble**, which works very differently for privacy and scalability:

- Grin has **no public addresses** on-chain, and transaction amounts are hidden.
- Every output on the Grin blockchain is a sealed cryptographic commitment `C = r*G + v*H`, where `v` is the exact amount of GRIN and `r` is a secret key (called a **blinding factor**) known only to the recipient.
- To prove that the hidden amount `v` is not negative (which would let someone create coins out of thin air), every output must also carry a **Bulletproof rangeproof** constructed using `r`, and every coinbase output needs a matching **coinbase kernel** signed with `r`.

Because Alice does not know Bob's secret key `r`, Alice literally **cannot** construct a valid Grin coinbase output paying Bob. Normally in Grin, sending coins requires sender and receiver to talk back and forth interactively. In a mining pool, you cannot hold an interactive signing round with dozens of miners in the split second a block is found.

## 4. G2Pool's core idea: Pre-signed binary payout coupons

If Alice cannot construct Bob's payout output when a block is found, Bob can construct and sign his own payout outputs **ahead of time** and publish them to the sharechain.

The obvious catch is that Bob does not know in advance *how much* GRIN he will earn when a block is eventually won. Pre-signing every possible exact nanogrin amount is impossible, and even pre-signing hundreds of coarse amounts (plus backups) would be huge.

G2Pool solves this with **binary denominations**, the same way cash bills can make any sum:

1. **Discrete payout units:** G2Pool divides Grin's 60 GRIN block subsidy (minus a 1-nanogrin finder floor) into **511 fixed units** (about 0.1174 GRIN per unit). That unit count is chosen so even a worst-case multi-miner payout fits comfortably inside Grin's block relay limits.
2. **9 power-of-two rows:** Each miner pre-signs **9 denominations** covering `1, 2, 4, 8, 16, 32, 64, 128`, and `256` units. Any payout from 1 to 511 units breaks down uniquely in binary into at most 9 coupons, one per set bit.
3. **12 backup coupons per row:** Grin forbids a block from creating an output commitment that already exists in the live unspent output (UTXO) set. If the pool wins several blocks while the same catalogue is active, Alice cannot reuse the exact same coupon for Bob twice. So Bob pre-signs **12 independent copies** of each denomination (108 pre-signed coupons total).

![Binary payout coupon matrix and winning block coinbase assembly](images/coupon-catalogue.png)

Walk through the example above. Suppose the sharechain window says Bob earned **53 units** (`32 + 16 + 4 + 1`). When Alice builds her mining template, she looks at rows `5`, `4`, `2`, and `0` of Bob's published catalogue. In each row, she scans slots `0` through `11` in order, skips any coupon whose commitment is already sitting in Grin's UTXO set, and drops the first unused coupon straight into the block's coinbase. If Alice finds a Grin block, Bob's wallet scans the chain and detects his payouts automatically without Alice and Bob ever talking.

### How peers verify a coupon's hidden amount

If Mimblewimble hides amounts inside `C = r*G + v*H`, how can Alice verify that Bob's "32-unit" coupon pays the stated amount?

Because coinbase outputs spend no inputs, a valid Grin coinbase kernel carries an excess equal to the blinding factor alone: `E = r*G`. Every peer knows the public denomination `v` for that row, so they check a single elliptic-curve equation without ever learning Bob's secret `r`:

```text
C == E + v*H
```

If that equation holds, the Bulletproof rangeproof is valid, the kernel's Schnorr signature is valid under public key `E`, and `E` also signed an authorization binding that coupon to Bob's pool account key, the pool ID, and the catalogue's epoch, then every peer knows for certain that the coupon is a genuine, valid Grin coinbase output for the exact amount `v`.

### Coupon reuse and forfeitures

Consensus ties coupon eligibility to the Grin chain and the contributing share.

- Mainnet and testnet require **1,440 blocks** of coinbase maturity. A share can use a catalogue at most **360 Grin blocks** after its epoch, and the payout window considers shares less than **1,080 Grin blocks** old. This reserves a maturity period for coupons throughout the eligible payout window.
- A coupon already unspent at the contributing share's Grin anchor cannot pay from that share. The account signature ties each coupon to its catalogue epoch and pool.
- An unusable coupon row forfeits its payout to the finder. This covers exhausted rows and selected coupons that fail value, signature, proof, ownership, or duplicate checks.
- The finder receives one fresh coinbase output containing its historical entitlement, credit from the current share, transaction fees, forfeited rows, and the subsidy remainder.

## 5. Embedding sharechain data in an unmodified Grin block

Stock Grin block headers have no arbitrary "extra data" or `OP_RETURN` field where a mining pool can stash a sharechain hash. Yet for a peer-to-peer pool to work, a share's proof of work *must* cryptographically commit to the pool ID, parent share, uncles, difficulty, coupon catalogue, and mempool commitment so nobody can take someone else's Grin proof of work and replay it on a different sharechain branch.

G2Pool solves this using a pair of cancelling **coinbase binding kernels**, with zero changes to Grin consensus:

1. When a miner prepares a share, they bundle all pool metadata (pool ID, parent Grin block, parent share, uncles, difficulty, catalogue, finder reward, compact proof hash, and mempool transaction hash) into a `Job` and sign it with their pool account key.
2. G2Pool hashes the 32-byte `job_id` followed by the 64-byte signature under the `BINDING_JOB` domain. It uses that digest to derive a public scalar `b` and constructs two zero-value coinbase kernels with opposite excesses, `E1 = +b*G` and `E2 = -b*G`. Because `+b*G + (-b*G) = 0`, the pair cancels out completely in Mimblewimble's block balance equation, adds zero UTXOs, touches no wallet keys, and leaves Grin's normal cumulative header offset (`total_kernel_offset = parent_offset + tx_offset`) untouched.
3. Grin sorts all kernels in a block by kernel hash. Every coupon, finder, and `E2` kernel is required to start with a hash byte of at least `0x01`. Miners initially include ordinary transactions regardless of kernel hash, varying a public nonce in `E1`'s signature until `E1` sorts strictly first among the block's kernels. If the search exhausts 4,096 attempts against a low-hash transaction kernel, subsequent selections on that native parent exclude transaction kernels below `0x01`, falling back to an empty transaction selection if necessary.
4. The share carries a compact Merkle proof showing that `E1` occupies the first appended kernel position under the Grin header's `kernel_root`. The proof of work commits to that header and, through `E1`, to the signed job. Grin compact blocks carry coinbase kernels in full and allow peers to reconstruct ordinary transactions from their mempools when available.

## 6. Verifying losing shares without downloading mempool transactions

A Grin block candidate can include ordinary transactions from the Grin mempool alongside its coinbase payouts.

Because the sharechain produces a new share every 10 seconds, a naive design would force peers to download every mempool transaction inside every losing share just to verify that the share's block header roots (its cryptographic commitments to outputs, rangeproofs, and kernels) are valid. When the mempool is busy, relaying full transaction bodies for shares that did not even win a Grin block would waste huge bandwidth and disk space.

G2Pool takes advantage of how Grin stores chain state in append-only **Prunable Merkle Mountain Ranges (PMMRs)**:

- Every G2Pool node already has the parent Grin block's PMMR peaks in its local embedded Grin node. A child block simply appends its new outputs, rangeproofs, and kernels (in sorted order) onto those parent peaks.
- For a **losing share** (below Grin's full network difficulty), the miner supplies a compact **reward-append proof** (bounded at **296,410 bytes**, matching the worst-case block of ordinary output/kernel pairs after cut-through) containing:
  - The 32-byte hashes of the ordinary output identifiers and rangeproofs, plus the sorted positions of the pool's coinbase outputs.
  - The ordinary transaction kernels. They let peers rebuild the kernel PMMR root, check kernel features, and sum transaction fees owed to the finder.
  - The block's UTXO bitmap root.
- To verify a losing share, peers compute the expected historical coupon payouts and both binding kernels. They append the reward data and the proof's hidden output hashes and mempool kernels to the parent Grin block's PMMR peaks and check all three header roots (`output_root`, `range_proof_root`, `kernel_root`). They derive the finder amount by adding the fees from the verified hidden kernels to the settlement remainder, then verify the finder reward against that amount. Losing-share validation omits the transaction body and cumulative kernel offset check.
- For a **winning share** (meeting Grin's full network difficulty), peers first verify the append proof and the derived finder reward. They can then match the proof against a Grin block already on-chain. When reconstructing a winner, they fetch the committed transaction body and check that its offset plus the parent header's cumulative offset equals the candidate header's cumulative offset. They assemble the block, confirm it reproduces the append proof, validate it through stock Grin consensus, and broadcast it to the Grin network.

## 7. Counting work, uncles, and fair rounding

### Rolling payout window

To decide who gets paid in a new block candidate, every node walks backward along the sharechain, visiting each primary share followed by its included uncles. The walk stops as soon as it hits any of three bounds:

- **2,047 historical share positions**, with one additional position reserved for the current candidate. An expired uncle still occupies a historical position.
- cumulative work reaching **twice Grin's current network difficulty**, including the candidate's reserved work. The final contribution can receive partial credit.
- a primary share anchored **1,080 or more Grin blocks** (about 18 hours) behind the current Grin head.

The candidate's assigned work, capped at Grin's difficulty, is reserved before walking historical contributions and allocated last. A new miner can earn credit on its first share. For a given parent, Grin head, and assigned difficulty, nodes can reuse the historical settlement calculation across finders.

### Why uncles exist

With a 10-second share interval across the internet, two miners will regularly find valid shares at nearly the same moment. Without a way to credit both, the slightly slower share would be orphaned and earn nothing, unfairly penalizing smaller or higher-latency miners.

G2Pool lets each new share reference up to **8 uncle shares** (competing siblings of its last 8 primary ancestors). For credited work `w`, a primary share earns weight `5w` for its miner, while an included uncle earns `4w` for the uncle's miner and `1w` for the primary miner who included it (an 80/20 split). That gives miners a direct financial reason to include competing shares quickly rather than ignoring them.

### Fair rounding for small miners

Because a block's subsidy is split into 511 discrete units (~0.1174 GRIN each), a small miner might earn a fraction of a unit on a single block, such as 0.3 units. Simply rounding down would starve small miners of payouts forever.

G2Pool orders contributors by account key and shifts the rounding boundaries by a deterministic offset derived from the parent Grin block hash. Each contributor receives the units whose boundaries fall within its weighted interval. All 511 units are allocated before forfeitures, and a miner with an entitlement of 0.3 units has about a 30% chance of receiving one unit.

## 8. Choosing the winning branch and adapting difficulty

### Bounded-history fork choice

In a normal blockchain, nodes score branches all the way back to the genesis block. On a 10-second sharechain, scoring back to day one would stop nodes from pruning old history and make joining a running pool painfully slow.

G2Pool scores retained branch contributions anchored within the most recent **64 Grin blocks**, about one hour. A contribution anchored `offset` blocks above the oldest height in that window adds `difficulty * min(offset + 1, 16)` to its branch score.

![Plateau+Taper fork-choice weight curve over the 64-block scoring horizon](images/fork-choice-curve.png)

The curve gives the newest 49 heights equal weight and tapers the oldest 15 heights.

Common verified prefixes cancel out when comparing two forks, and exact ties break deterministically by lowest share ID.

### Difficulty retargeting and reviving an idle pool

To target one share every 10 seconds, G2Pool estimates the work rate from up to 2,160 recent receipts, including uncles. Sampling finishes the last primary share and its uncles together, so a sample can contain up to 2,168 receipts. The estimate uses elapsed time and cumulative work between approximately the 10th and 90th timestamp percentiles.

An empty pool starts with a root job at `ceil(native_difficulty / 4096)`, floored at Grin's graph weight. When the pool has been idle for at least six Grin blocks, the starting difficulty halves for each full six-block interval, subject to the same graph-weight floor. The peer admission difficulty threshold also decays during inactivity.

## 9. How a G2Pool node runs end-to-end

A single `g2pool` binary runs four tightly integrated components together: an embedded Grin node, an embedded Grin wallet, the sharechain engine, and a local Stratum server.

- Your Grin seed derives both the Grin wallet keys and the G2Pool account key. The wallet pre-generates its 108-coupon catalogue and replaces used slots as needed. It renews the catalogue as its epoch ages. The wallet worker refreshes against the embedded Grin chain. With a canonical scan checkpoint and no pending transactions, it can scan just the newly added blocks. A reorganization triggers reconciliation of spent outputs and pending sends.
- A new node validates the shares, catalogues, and coupon pages needed for branch selection and payouts using its own Grin chain. It learns candidate tips from peers and publishes jobs after the embedded Grin node synchronizes and G2Pool finishes preparing work.
- **Sharechain identity:** Each pool's `pool_id` is derived from its consensus version, pool key, and Grin genesis hash. Peers verify `pool_id` during the TCP handshake so nodes with mismatched consensus rules, pool keys, or Grin chains cannot mix sharechains, while TCP wire framing (`G2P1`) and the local LMDB storage format remain independent.
- Pool peers speak over framed TCP. Control frames take priority when choosing the next frame to write. A bulk frame already being written finishes first. New shares whose compact proof fits in a small control frame can be pushed directly to peers.
- Each share refers to a specific Grin block hash. After a reorganization, G2Pool selects work against the new canonical chain and updates Stratum jobs once the new view is ready.
- The sharechain uses a local LMDB database with a configurable size budget of 2 GiB by default. Garbage collection prunes older objects, subject to the history and references the node still needs.

The daemon also serves local status and withdrawal commands. An optional read-only HTTP API caches its status snapshots for two seconds and refreshes them when requested. See the [operator and miner guide](guide.md) for listener options and wallet commands.
