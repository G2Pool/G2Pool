# How G2Pool Works

This guide explains G2Pool from the ground up. You do not need to know how P2Pool or Mimblewimble work beforehand; each section builds on the previous one.

## 1. Why mining pools exist, and why centralized pools are a tradeoff

Mining Grin solo is like buying lottery tickets. Even if your hardware runs around the clock, a small miner can wait months between winning blocks.

Traditional mining pools smooth out that variance. Everyone points their hardware at a pool operator's server, submits lower-difficulty proofs of work (called **shares**) to prove they are working, and gets paid proportionally whenever the pool finds a Grin block.

The tradeoff is trust and centralization. A traditional pool operator chooses which transactions go into blocks, holds miners' unpaid balances until a payout threshold is reached, charges fees, and can freeze accounts or disappear.

## 2. How a peer-to-peer mining pool works

A peer-to-peer mining pool (pioneered by Bitcoin and Monero P2Pool) removes the central operator completely.

Instead of sending shares to one company's server, every miner runs their own node and links their shares together into a shared mini-blockchain called a **sharechain**. The sharechain works just like a normal blockchain, except it targets a much faster pace: one share roughly every **10 seconds**, at a much lower difficulty than Grin itself.

Here is the key trick: every share on the sharechain is actually a **real Grin block candidate** built on top of the latest Grin block.

- Most of the time, a share meets the pool's easier difficulty but not Grin's full network difficulty. That **losing share** is still valuable: it enters the sharechain as cryptographic proof that its miner did real work.
- Eventually, one of those shares happens to meet Grin's full network difficulty too. Because it was already built as a valid Grin block, it is immediately broadcast to the Grin network as a **winning block**.
- Inside every block's coinbase (the transaction that creates the newly minted 60 GRIN reward), the miner includes payouts for everyone who contributed work in the recent sharechain window. Because every node follows the exact same deterministic rules to calculate those payouts, peers will only accept a share if it pays the right miners the right amounts.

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

### Why coupons never collide, stall the pool, or get poisoned

Four consensus rules keep the coupon system safe even against buggy or malicious miners:

- **The 360 + 1,080 = 1,440 maturity rule:** Grin coinbase outputs cannot be spent for **1,440 blocks** (about 24 hours). A coupon catalogue is tied to a recent Grin block height (its **epoch**) and can only be cited by shares mined within **360 Grin blocks** (about 6 hours) of that epoch. Meanwhile, payout windows look back at most **1,080 Grin blocks** (about 18 hours). Because `360 + 1,080 = 1,440`, once any coupon lands in a winning Grin block it is mathematically guaranteed to stay unspent in Grin's UTXO set for the entire remaining lifetime of every share that could possibly cite it. A coupon can never be spent, vanish from the UTXO set, and accidentally get selected a second time.
- **No pre-existing UTXOs:** Every peer verifies that a selected coupon was *not* already unspent on Grin when the miner's share was mined. Combined with Bob's account authorization signature, no one can point at someone else's existing output or poison another miner's payout.
- **Forfeiture to the block finder:** If a miner publishes a malformed coupon (wrong amount, bad proof, bad signature, already on-chain at birth, or duplicate commitment) or runs out of all 12 backups in a row, that row's payout goes to the block finder instead of stalling block creation. A broken or malicious catalogue can never halt the pool.
- **Single finder output:** The miner who actually finds the block does not spend their own coupons. Their historical entitlement, their current share's entitlement, all Grin transaction fees in the block, any forfeited rows, and the tiny rounding remainder all collapse into one fresh coinbase output created on the spot.

## 5. Embedding sharechain data in an unmodified Grin block

Stock Grin block headers have no arbitrary "extra data" or `OP_RETURN` field where a mining pool can stash a sharechain hash. Yet for a peer-to-peer pool to work, a share's proof of work *must* cryptographically commit to the pool ID, parent share, uncles, difficulty, coupon catalogue, and mempool commitment so nobody can take someone else's Grin proof of work and replay it on a different sharechain branch.

G2Pool solves this using a pair of cancelling **coinbase binding kernels**, with zero changes to Grin consensus:

1. When a miner prepares a share, they bundle all pool metadata (pool ID, parent Grin block, parent share, uncles, difficulty, catalogue, finder reward, compact proof hash, and mempool transaction hash) into a `Job` and sign it with their pool account key.
2. G2Pool hashes the 32-byte `job_id` followed by the 64-byte signature under the `BINDING_JOB` domain. It uses that digest to derive a public scalar `b` and constructs two zero-value coinbase kernels with opposite excesses, `E1 = +b*G` and `E2 = -b*G`. Because `+b*G + (-b*G) = 0`, the pair cancels out completely in Mimblewimble's block balance equation, adds zero UTXOs, touches no wallet keys, and leaves Grin's normal cumulative header offset (`total_kernel_offset = parent_offset + tx_offset`) untouched.
3. Grin sorts all kernels in a block by kernel hash. Every coupon, finder, and `E2` kernel is required to start with a hash byte of at least `0x01`. Miners initially include ordinary transactions regardless of kernel hash, varying a public nonce in `E1`'s signature until `E1` sorts strictly first among the block's kernels. If the search exhausts 4,096 attempts against a low-hash transaction kernel, subsequent selections on that native parent exclude transaction kernels below `0x01`, falling back to an empty transaction selection if necessary.
4. Alongside the signed job and nonce, the share carries a compact Merkle proof showing that `E1` sits at the first appended kernel position under the Grin header's `kernel_root`. Because Cuckatoo proof of work hashes the header (including `kernel_root`), mining the block commits directly to that signed share, and because stock Grin compact blocks always transmit coinbase kernels in full, every Grin peer hydrates winning pool blocks directly from its mempool.

## 6. Verifying losing shares without downloading mempool transactions

A real Grin block candidate does not only hold coinbase payouts; it also includes normal user transactions from the Grin mempool.

Because the sharechain produces a new share every 10 seconds, a naive design would force peers to download every mempool transaction inside every losing share just to verify that the share's block header roots (its cryptographic commitments to outputs, rangeproofs, and kernels) are valid. When the mempool is busy, relaying full transaction bodies for shares that did not even win a Grin block would waste huge bandwidth and disk space.

G2Pool takes advantage of how Grin stores chain state in append-only **Prunable Merkle Mountain Ranges (PMMRs)**:

- Every G2Pool node already has the parent Grin block's PMMR peaks in its local embedded Grin node. A child block simply appends its new outputs, rangeproofs, and kernels (in sorted order) onto those parent peaks.
- For a **losing share** (below Grin's full network difficulty), the miner supplies a compact **reward-append proof** (bounded at **296,410 bytes**, matching the worst-case block of ordinary output/kernel pairs after cut-through) containing:
  - the 32-byte hashes of the non-reward (mempool) output identifiers and rangeproofs, plus the sorted slot indices where the pool's coinbase outputs sit;
  - the mempool transaction kernels (small records, needed both to rebuild the kernel PMMR root and to sum the exact transaction fees owed to the block finder while confirming none of them are extra coinbase kernels); and
  - the block's UTXO bitmap root.
- To verify a losing share, peers compute the expected historical coupon payouts and both binding kernels. They append the reward data and the proof's hidden output hashes and mempool kernels to the parent Grin block's PMMR peaks and check all three header roots (`output_root`, `range_proof_root`, `kernel_root`). They derive the finder amount by adding the fees from the verified hidden kernels to the settlement remainder, then verify the finder reward against that amount. Losing-share validation omits the transaction body and cumulative kernel offset check.
- For a **winning share** (meeting Grin's full network difficulty), peers first verify the append proof and the derived finder reward. They can then match the proof against a Grin block already on-chain. When reconstructing a winner, they fetch the committed transaction body and check that its offset plus the parent header's cumulative offset equals the candidate header's cumulative offset. They assemble the block, confirm it reproduces the append proof, validate it through stock Grin consensus, and broadcast it to the Grin network.

## 7. Counting work, uncles, and fair rounding

### Rolling payout window

To decide who gets paid in a new block candidate, every node walks backward along the sharechain, visiting each primary share followed by its included uncles. The walk stops as soon as it hits any of three bounds:

- **2,048 share positions** (an expired uncle still occupies a position),
- cumulative share work reaching **twice Grin's current network difficulty** (the final share that crosses the cap is credited only up to the remaining budget), or
- a primary share anchored **1,080 or more Grin blocks** (about 18 hours) behind the current Grin head.

The candidate share's *own* work (capped at Grin's network difficulty) is also counted as a fixed final slice of the window. That gives two clean properties: even a brand-new miner or a lone miner starting an empty pool earns credit on their very first share, and the historical payout calculation for all prior contributors does not depend on which miner finds the next share (so nodes can pre-compute and reuse one payout plan per sharechain tip and Grin head).

### Why uncles exist

With a 10-second share interval across the internet, two miners will regularly find valid shares at nearly the same moment. Without a way to credit both, the slightly slower share would be orphaned and earn nothing, unfairly penalizing smaller or higher-latency miners.

G2Pool lets each new share reference up to **8 uncle shares** (competing siblings of its last 8 primary ancestors). For credited work `w`, a primary share earns weight `5w` for its miner, while an included uncle earns `4w` for the uncle's miner and `1w` for the primary miner who included it (an 80/20 split). That gives miners a direct financial reason to include competing shares quickly rather than ignoring them.

### Fair rounding for small miners

Because a block's subsidy is split into 511 discrete units (~0.1174 GRIN each), a small miner might earn a fraction of a unit on a single block, such as 0.3 units. Simply rounding down would starve small miners of payouts forever.

Instead, G2Pool places every contributor's work weight along a single ordered line `[0, W)` and shifts all rounding boundaries by a deterministic random offset derived from the parent Grin block hash. Each miner receives the number of integer unit boundaries crossed by their interval. Every block's payouts still add up to exactly 511 units, and a miner whose work equals 0.3 units wins 1 unit 30% of the time and 0 units 70% of the time. Over time, every miner's expected payout matches their exact share of work without carrying balances across blocks.

## 8. Choosing the winning branch and adapting difficulty

### Bounded-history fork choice

In a normal blockchain, nodes score branches all the way back to the genesis block. On a 10-second sharechain, scoring back to day one would stop nodes from pruning old history and make joining a running pool painfully slow.

Instead, G2Pool scores competing branches strictly over the most recent **64 Grin blocks** (about one hour of history). Each share anchored `offset` blocks above the oldest block in that 64-block window contributes `difficulty * min(offset + 1, 16)` to its branch score.

![Plateau+Taper fork-choice weight curve over the 64-block scoring horizon](images/fork-choice-curve.png)

This **Plateau+Taper** curve avoids two traps of naive bounded windows:

- **No withholding bonus:** If newer blocks simply had a strictly higher linear multiplier, an attacker could briefly hold back a share and re-anchor it to a newer Grin block for extra score. Keeping the newest 49 blocks on a flat plateau (`weight = 16`) removes that incentive completely.
- **No score cliffs:** If all 64 blocks had equal weight with a sudden drop to zero at block 64, a burst of shares aging out of the window could trigger abrupt branch flips. Tapering the oldest 15 blocks linearly from 15 down to 1 lets old work exit smoothly.

Common verified prefixes cancel out when comparing two forks, and exact ties break deterministically by lowest share ID.

### Difficulty retargeting and reviving an idle pool

To hold the 10-second share target, G2Pool continuously retargets difficulty over a roughly 6-hour window that samples up to 2,160 shares plus any remaining uncles on the final sampled primary frame, for a maximum of 2,168 shares. G2Pool trims the highest 10% and lowest 10% of timestamps in the window so a small group of peers with skewed clocks cannot manipulate difficulty.

G2Pool also has no hardcoded pool genesis block. An empty pool starts mining a root job at a small fraction of Grin's network difficulty (`ceil(native_difficulty / 4096)`, floored at Grin's graph weight). If an active pool goes quiet for 6 or more Grin blocks without a share, its difficulty halves once for every complete 6-block idle interval, and peer admission filters halve in lockstep. That lets even a single small miner revive a quiet pool without permission.

## 9. How a G2Pool node runs end-to-end

A single `g2pool` binary runs four tightly integrated components together: an embedded Grin node, an embedded Grin wallet, the sharechain engine, and a local Stratum server.

- **Wallet and coupon lifecycle:** Your 24-word Grin seed derives both your normal Grin wallet keys and your G2Pool account key. In the background, G2Pool pre-generates your 108-coupon catalogue, attaches it to your shares, and automatically refreshes backup slots as coupons get used in winning blocks or as the 6-hour epoch ages. Because the wallet runs right beside the embedded Grin node, it continuously scans new Grin blocks to detect both your finder outputs and any coupon outputs other miners included for you.
- **Joining a running pool (cold join):** A new node never needs months of sharechain history. Once its embedded Grin node is synced, it connects to G2Pool peers, learns candidate tips, fetches only the shares, catalogues, and coupon pages needed to validate the active 64-block scoring horizon and payout window, verifies everything independently against its own Grin chain, and begins publishing Stratum jobs.
- **Sharechain identity:** Each pool's `pool_id` is derived from its consensus version, pool key, and Grin genesis hash. Peers verify `pool_id` during the TCP handshake so nodes with mismatched consensus rules, pool keys, or Grin chains cannot mix sharechains, while TCP wire framing (`G2P1`) and the local LMDB storage format remain independent.
- **Fast share propagation:** Pool peers speak directly over framed TCP. Control messages always take priority over bulk sync data on the same connection so live share announcements never stall behind a cold-join download, and fresh shares whose compact proof fits in a small control frame are pushed in a single hop without waiting for a round-trip request.
- **Grin reorganizations:** Every share is anchored to a specific Grin block hash. If the Grin blockchain reorganizes, shares anchored on the orphaned Grin fork automatically fail validation on the new canonical chain, and G2Pool re-evaluates its tip and pushes updated Stratum jobs on the new Grin head.
- **Bounded storage:** Sharechain objects live in a local LMDB database with a configurable size budget (2 GiB by default). Background garbage collection automatically prunes shares and catalogues that have aged past the active scoring and payout windows so disk usage stays bounded indefinitely.
