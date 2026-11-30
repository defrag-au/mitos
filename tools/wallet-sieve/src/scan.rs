//! The sieve — parallel raw-byte search over chunk files, decode on hit.
//!
//! Workers pull chunk numbers off a shared queue, `fs::read` the raw file and
//! memmem it for the patterns. Only a HIT chunk gets block treatment: a fuzzy
//! slot-seek (`open_blocks` with an empty hash) to the chunk's first slot,
//! then per-block memmem again so only hit BLOCKS pay for a full decode. Hits
//! are rare for any one wallet, so the steady state is disk-bandwidth-bound
//! byte scanning — that is the entire design.
//!
//! Two passes share this machinery:
//! - **cred scan** (pass A): patterns are the wallet's 28-byte credentials;
//!   hits are outputs paying the wallet.
//! - **sweep scan** (pass B): patterns are the wallet's own 32-byte tx hashes
//!   (a spending tx carries the source hash raw in its input), catching
//!   spends that left no change output behind. Uses Aho-Corasick because the
//!   pattern set is hundreds wide.
//!
//! The newest chunk file is deliberately excluded: it is still growing
//! (Mithril semantics), and pallas-hardano's own reader pops it for the same
//! reason. The tail belongs to the spool, not the sieve.

use std::path::Path;

use anyhow::Result;
// The scanning machine itself lives in `chain-sieve` (shared with
// token-ledger's sieve walk); re-exported so call sites keep their names.
pub use chain_sieve::{Needles, ScanStats, list_chunks};
use pallas_addresses::{Address, ShelleyDelegationPart, ShelleyPaymentPart};
use pallas_traverse::MultiEraBlock;

use crate::progress::{Prog, Progress};

/// A native asset that moved: policy + on-chain name (both hex) + quantity.
/// Identity, not just a count — "received 3 assets" is not a story, "received
/// HOSKY Cash Grab #1729" is.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AssetUnit {
    pub policy: String,
    pub name_hex: String,
    pub quantity: u64,
}

/// Per-output cap on recorded identities.
///
/// **This has to be generous, and a small value is actively WRONG.** A
/// collector's UTxO routinely carries hundreds of assets, and a sale spends
/// that whole UTxO and takes the remainder back as change. Classification
/// nets the two, so the assets that stayed cancel and only the ones that
/// left survive — which is exactly the story a card wants to tell. But that
/// only works if BOTH sides were recorded in full: truncate them and the
/// surviving evidence is whichever units happened to sort first, so a sale
/// out of a 217-asset UTxO netted to *nothing* under the original cap of 16.
///
/// This is a guard against a pathological dust sweep, not a budget.
const MAX_UNITS_PER_OUTPUT: usize = 1024;

/// One output paying the target.
pub struct OutHit {
    pub index: u32,
    pub lovelace: u64,
    pub assets: u32,
    pub units: Vec<AssetUnit>,
    /// The output's payment credential — always present for a hit, since only
    /// Shelley addresses carry credentials to match; `None` is defensive.
    ///
    /// A [`Payment::Script`] here is the gap between what a stake-keyed sieve
    /// sees and what a wallet shows. An offer, a listing or an order parks
    /// funds at a contract address that keeps the customer's delegation — so
    /// the money still earns the wallet its rewards and still matches the
    /// credential scan, while being completely beyond the reach of its
    /// spending key. Netting without this reports a 147 ₳ offer as a 1.4 ₳
    /// fee.
    ///
    /// The HASH rather than a flag, both ways round: which contract it is
    /// decides whether a later spend is a DEX order filled or a listing
    /// pulled, and which KEY it is tells the qualifying count which
    /// signatures are the wallet's own.
    pub payment: Option<Payment>,
}

impl OutHit {
    /// The script this output sits at, when it pays a script.
    pub fn script(&self) -> Option<[u8; 28]> {
        self.payment.and_then(Payment::script)
    }
}

/// A Shelley payment credential.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Payment {
    /// A key hash — spendable by whoever holds that key.
    Key([u8; 28]),
    /// A script hash — spendable only on the script's terms.
    Script([u8; 28]),
}

impl Payment {
    pub fn script(self) -> Option<[u8; 28]> {
        match self {
            Payment::Script(h) => Some(h),
            Payment::Key(_) => None,
        }
    }

    pub fn key(self) -> Option<[u8; 28]> {
        match self {
            Payment::Key(h) => Some(h),
            Payment::Script(_) => None,
        }
    }
}

/// One transaction that touches the target credentials.
pub struct FoundTx {
    /// Which batch target this hit belongs to (index into the `targets`
    /// slice given to [`cred_scan`]). A tx paying two watched wallets yields
    /// one FoundTx per wallet, each with its own out_hits.
    pub target_idx: usize,
    pub slot: u64,
    /// Position within the block — with `slot` this is a total order.
    pub tx_idx: u32,
    pub hash: [u8; 32],
    pub out_hits: Vec<OutHit>,
    /// Every input outref, for spend classification + sender resolution.
    pub inputs: Vec<([u8; 32], u32)>,
    pub total_outputs: u32,
    /// Outputs NOT paying the target: (address, lovelace). For a send these
    /// are the destinations — the counterparty side no resolution pass can
    /// otherwise name.
    pub other_outputs: Vec<(String, u64)>,
    /// Assets this transaction MINTED or BURNED, positive for minted.
    ///
    /// The only place "these assets did not exist before" is a fact rather
    /// than a guess. Netting inputs against outputs cannot tell a mint from a
    /// purchase — both look like assets arriving from a counterparty you just
    /// paid — so without this field a delivery can only ever be inferred from
    /// its shape. The tx is already decoded here, so reading it is free.
    pub minted: Vec<MintedUnit>,
    /// Distinct SCRIPT payment credentials among ALL of this transaction's
    /// outputs, the wallet's and everybody else's.
    ///
    /// What the qualifying count asks of a tx it did not decode itself: a swap
    /// pays a pool, an order pays an order contract, a listing pays a
    /// marketplace. The counterparty outputs are where those scripts sit, so
    /// restricting this to `out_hits` would miss a batcher's fill entirely.
    pub script_outputs: Vec<[u8; 28]>,
    /// `blake2b-224` of every vkey witness — the key hashes that SIGNED.
    ///
    /// The qualifying count's "did the wallet itself do this" test: a DEX
    /// batcher's fill pays the wallet and touches the pool, but only the
    /// batcher signs it. Read off the witness set of a tx the sieve already
    /// matched, so it costs a hash per signature on hit txs and nothing
    /// chain-wide.
    ///
    /// Byron BOOTSTRAP witnesses are deliberately not hashed: their payload
    /// commits to a chain code alongside the key, so the key's hash is not a
    /// credential any Shelley address names, and could never equal a wallet's
    /// stake or payment key hash. Skipping them loses nothing a stake-keyed
    /// target could match.
    pub signers: Vec<[u8; 28]>,
}

/// One asset's mint-field entry. Signed: a burn is a negative quantity, and
/// collapsing that to "touched the mint field" would call a burn a mint.
#[derive(Clone, Debug)]
pub struct MintedUnit {
    pub policy: String,
    pub name_hex: String,
    pub quantity: i64,
}

/// Forward chain-sieve's progress into this tool's `Progress` enum.
fn fwd<'x>(on: Prog<'x>) -> impl Fn(chain_sieve::ScanProgress<'_>) + Sync + use<'x> {
    move |sp| {
        on(Progress::Scan {
            pass: sp.pass,
            done: sp.done,
            total: sp.total,
            gb_per_s: sp.gb_per_s,
        })
    }
}

/// Pass A: find every tx with an output paying any target's credentials —
/// MANY wallets in ONE sweep (scan cost is chain-size-bound, so everyone
/// queued rides the same pass). Hits are attributed per target.
pub fn cred_scan(
    immutable: &Path,
    chunks: &[u64],
    targets: &[Vec<[u8; 28]>],
    threads: usize,
    on: Prog<'_>,
) -> Result<(Vec<FoundTx>, ScanStats)> {
    let flat: Vec<Vec<u8>> = targets
        .iter()
        .flatten()
        .map(|c| c.as_slice().to_vec())
        .collect();
    let on = fwd(on);
    chain_sieve::scan_extract(
        immutable,
        chunks,
        threads,
        "cred",
        &on,
        || Needles::new(&flat).expect("cred needles"),
        &|block, _needles, out| {
            extract_cred_hits(block, targets, out);
        },
    )
}

/// Pass B: find every tx whose INPUTS name one of the wallet's own tx hashes.
/// `owned` filters to outrefs the wallet actually owned (a hash hit alone also
/// matches strangers spending sibling outputs of a tx that paid us).
pub fn sweep_scan(
    immutable: &Path,
    chunks: &[u64],
    own_hashes: &[[u8; 32]],
    owned: &crate::classify::OwnedSet,
    threads: usize,
    on: Prog<'_>,
) -> Result<(Vec<FoundTx>, ScanStats)> {
    let flat: Vec<Vec<u8>> = own_hashes.iter().map(|h| h.as_slice().to_vec()).collect();
    let on = fwd(on);
    chain_sieve::scan_extract(
        immutable,
        chunks,
        threads,
        "sweep",
        &on,
        || Needles::new(&flat).expect("sweep needles"),
        &|block, needles, out| {
            extract_sweep_hits(block, needles, owned, out);
        },
    )
}

/// 32-byte pallas `Hash` → owned array.
/// The transaction's mint field, flattened. Empty for the overwhelming
/// majority of transactions, which mint nothing.
fn minted_units(tx: &pallas_traverse::MultiEraTx<'_>) -> Vec<MintedUnit> {
    tx.mints()
        .iter()
        .flat_map(|pa| {
            let policy = hex::encode(pa.policy());
            pa.assets()
                .iter()
                .map(|a| MintedUnit {
                    policy: policy.clone(),
                    name_hex: hex::encode(a.name()),
                    // Signed on purpose — `any_coin` keeps the sign, and a
                    // burn must not read as a mint. Saturating rather than
                    // wrapping: a quantity past i64 is absurd, and wrapping
                    // one would flip a mint into a burn.
                    quantity: a.any_coin().clamp(i64::MIN as i128, i64::MAX as i128) as i64,
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

fn h32(h: impl AsRef<[u8]>) -> [u8; 32] {
    let mut out = [0u8; 32];
    out.copy_from_slice(h.as_ref());
    out
}

/// The payment credential this address pays to, when Shelley.
///
/// Byron addresses carry no Shelley credential, so `None`.
fn addr_payment(addr: &Address) -> Option<Payment> {
    match addr {
        Address::Shelley(sh) => match sh.payment() {
            ShelleyPaymentPart::Script(h) => h.as_slice().try_into().ok().map(Payment::Script),
            ShelleyPaymentPart::Key(h) => h.as_slice().try_into().ok().map(Payment::Key),
        },
        _ => None,
    }
}

/// Distinct script payment credentials across a transaction's outputs.
fn script_outputs(outputs: &[pallas_traverse::MultiEraOutput<'_>]) -> Vec<[u8; 28]> {
    let mut out: Vec<[u8; 28]> = Vec::new();
    for o in outputs {
        if let Some(h) = o
            .address()
            .ok()
            .as_ref()
            .and_then(addr_payment)
            .and_then(Payment::script)
            && !out.contains(&h)
        {
            out.push(h);
        }
    }
    out
}

/// `blake2b-224` of each distinct vkey witness — the key hashes that signed.
/// Bootstrap (Byron) witnesses are skipped; see [`FoundTx::signers`].
fn signers(tx: &pallas_traverse::MultiEraTx<'_>) -> Vec<[u8; 28]> {
    let mut out: Vec<[u8; 28]> = Vec::new();
    for w in tx.vkey_witnesses() {
        let k = key_hash(w.vkey.as_ref());
        if !out.contains(&k) {
            out.push(k);
        }
    }
    out
}

/// `blake2b-224` of a raw ed25519 public key — the same 28-byte credential an
/// address's key part carries.
fn key_hash(vkey: &[u8]) -> [u8; 28] {
    let h = pallas_crypto::hash::Hasher::<224>::hash(vkey);
    let mut k = [0u8; 28];
    k.copy_from_slice(h.as_ref());
    k
}

/// The two 28-byte credential slots of an output address, when Shelley.
fn addr_creds(addr: &Address) -> (Option<[u8; 28]>, Option<[u8; 28]>) {
    match addr {
        Address::Shelley(sh) => {
            let p = match sh.payment() {
                ShelleyPaymentPart::Key(h) | ShelleyPaymentPart::Script(h) => {
                    h.as_slice().try_into().ok()
                }
            };
            let d = match sh.delegation() {
                ShelleyDelegationPart::Key(h) | ShelleyDelegationPart::Script(h) => {
                    h.as_slice().try_into().ok()
                }
                _ => None,
            };
            (p, d)
        }
        _ => (None, None),
    }
}

/// Also the tail-spool extraction path — the spool hands decoded blocks
/// straight here so chunks and tail share one attribution code path.
pub(crate) fn extract_cred_hits(
    block: &MultiEraBlock<'_>,
    targets: &[Vec<[u8; 28]>],
    out: &mut Vec<FoundTx>,
) {
    let slot = block.slot();
    for (ti, tx) in block.txs().iter().enumerate() {
        // PHASE-2 FAILURE: the block declares this transaction invalid, so
        // the ledger never created these outputs. The sieve's whole job is
        // "did this wallet receive anything", and a phantom credit answers it
        // WRONG in the direction a user would notice — funds shown arriving
        // that never arrived. Its body decodes perfectly, which is why this
        // has to be an explicit check rather than something a decode error
        // would have caught.
        if !tx.is_valid() {
            continue;
        }
        let outputs = tx.outputs();
        // Decode each output once; per-output, which targets it pays.
        struct Decoded {
            address: String,
            lovelace: u64,
            assets: u32,
            units: Vec<AssetUnit>,
            matched: Vec<usize>,
            payment: Option<Payment>,
        }
        let mut decoded: Vec<Decoded> = Vec::with_capacity(outputs.len());
        let mut any = false;
        let mut scripts: Vec<[u8; 28]> = Vec::new();
        for o in outputs.iter() {
            let Ok(addr) = o.address() else { continue };
            let (p, d) = addr_creds(&addr);
            let payment = addr_payment(&addr);
            if let Some(h) = payment.and_then(Payment::script)
                && !scripts.contains(&h)
            {
                scripts.push(h);
            }
            let matched: Vec<usize> = targets
                .iter()
                .enumerate()
                .filter(|(_, creds)| {
                    creds
                        .iter()
                        .any(|c| p.as_ref() == Some(c) || d.as_ref() == Some(c))
                })
                .map(|(t, _)| t)
                .collect();
            any |= !matched.is_empty();
            let value = o.value();
            let assets: u32 = value
                .assets()
                .iter()
                .map(|pa| pa.assets().len() as u32)
                .sum();
            // Identities only for outputs that pay a target — the rest are
            // counterparty outputs, where the address is the story.
            let units: Vec<AssetUnit> = if matched.is_empty() {
                Vec::new()
            } else {
                value
                    .assets()
                    .iter()
                    .flat_map(|pa| {
                        let policy = hex::encode(pa.policy());
                        pa.assets()
                            .iter()
                            .map(|a| AssetUnit {
                                policy: policy.clone(),
                                name_hex: hex::encode(a.name()),
                                quantity: a.any_coin().unsigned_abs() as u64,
                            })
                            .collect::<Vec<_>>()
                    })
                    .take(MAX_UNITS_PER_OUTPUT)
                    .collect()
            };
            if assets as usize > MAX_UNITS_PER_OUTPUT {
                // Netting can no longer be trusted for this output — say so
                // rather than quietly showing a wrong (or empty) move list.
                tracing::warn!(
                    assets,
                    cap = MAX_UNITS_PER_OUTPUT,
                    "output exceeds unit cap; asset moves for this tx are partial"
                );
            }
            decoded.push(Decoded {
                address: addr.to_string(),
                lovelace: value.coin(),
                assets,
                units,
                matched,
                payment,
            });
        }
        if !any {
            continue;
        }
        // Witnesses are read only for a tx that already matched, so the
        // signer test adds a hash per signature on hits and nothing else.
        let signed_by = signers(tx);
        let inputs: Vec<([u8; 32], u32)> = tx
            .consumes()
            .iter()
            .map(|i| (h32(i.hash()), i.index() as u32))
            .collect();
        let hash = h32(tx.hash());
        // Decoded once for the whole tx, not per target: the mint field is a
        // property of the transaction, and two watched wallets in one mint
        // both want the same answer.
        let minted = minted_units(tx);
        for (t, _) in targets.iter().enumerate() {
            let mut out_hits = Vec::new();
            let mut other_outputs = Vec::new();
            for (idx, d) in decoded.iter().enumerate() {
                if d.matched.contains(&t) {
                    out_hits.push(OutHit {
                        index: idx as u32,
                        lovelace: d.lovelace,
                        assets: d.assets,
                        units: d.units.clone(),
                        payment: d.payment,
                    });
                } else {
                    other_outputs.push((d.address.clone(), d.lovelace));
                }
            }
            if out_hits.is_empty() {
                continue;
            }
            out.push(FoundTx {
                target_idx: t,
                slot,
                tx_idx: ti as u32,
                hash,
                out_hits,
                inputs: inputs.clone(),
                total_outputs: outputs.len() as u32,
                other_outputs,
                minted: minted.clone(),
                script_outputs: scripts.clone(),
                signers: signed_by.clone(),
            });
        }
    }
}

fn extract_sweep_hits(
    block: &MultiEraBlock<'_>,
    _needles: &Needles<'_>,
    owned: &crate::classify::OwnedSet,
    out: &mut Vec<FoundTx>,
) {
    let slot = block.slot();
    for (ti, tx) in block.txs().iter().enumerate() {
        // PHASE-2 FAILURE — and the sweep is the worse half. An invalid
        // transaction NAMES the inputs it meant to spend without consuming
        // them, so without this the sieve reads an owned UTxO as swept away
        // while it is still sitting there.
        if !tx.is_valid() {
            continue;
        }
        let inputs: Vec<([u8; 32], u32)> = tx
            .consumes()
            .iter()
            .map(|i| (h32(i.hash()), i.index() as u32))
            .collect();
        if !inputs.iter().any(|oref| owned.contains_key(oref)) {
            continue;
        }
        let outputs = tx.outputs();
        let other_outputs = outputs
            .iter()
            .filter_map(|o| {
                let addr = o.address().ok()?;
                Some((addr.to_string(), o.value().coin()))
            })
            .collect();
        out.push(FoundTx {
            target_idx: 0,
            slot,
            tx_idx: ti as u32,
            hash: h32(tx.hash()),
            out_hits: Vec::new(),
            inputs,
            total_outputs: outputs.len() as u32,
            other_outputs,
            // Pass B sweeps txs that SPEND a known output — a wallet giving
            // something up. Its mint field is read here too: a burn is exactly
            // this shape, and calling it a plain send would hide the asset
            // ceasing to exist.
            minted: minted_units(tx),
            script_outputs: script_outputs(&outputs),
            signers: signers(tx),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::key_hash;

    /// pallas-crypto's documented vector for "the 28-byte digest used for
    /// public key addresses" — the same pin wallet-trace's witness module
    /// uses. Wrong algorithm or width would make no signature ever match.
    #[test]
    fn a_key_hash_is_blake2b_224() {
        assert_eq!(
            hex::encode(key_hash(b"My Public Key")),
            "c123c9bc0e9e31a20a4aa23518836ec5fb54bdc85735c56b38eb79a5"
        );
    }
}
