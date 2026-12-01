//! Qualifying transactions — a COUNT of the trades a wallet made, not a story.
//!
//! A transaction the sieve found for a wallet counts **once** as qualifying
//! when either:
//!
//! - **(a) it touches an allow-listed script** — pays to one (any output, the
//!   wallet's or a counterparty's) or spends an output the wallet held at one.
//!   The allow-list is DEX order/request/pool contracts and NFT marketplace
//!   contracts; see [`allow_list`].
//! - **(b) market-ledger has an event for it** — any of the nine kinds the
//!   ledger writes (`sold`, `offer_accepted`, `collection_offer_accepted`,
//!   `listed`, `price_change`, `delisted`, `offer_created`, `offer_updated`,
//!   `offer_cancelled`).
//!
//! Plain transfers and unknown scripts count for nothing.
//!
//! **Only a transaction the wallet SIGNED is considered at all** — one with a
//! vkey witness whose key hash is the wallet's stake key or one of its payment
//! keys (see [`evidence`]). That is what makes a swap count once: the wallet
//! signs the order, the batcher signs the fill. The deliberate consequences:
//!
//! - a DEX fill, an airdrop, or any payment arriving from someone else's
//!   transaction counts for nothing;
//! - a PASSIVE NFT sale — a buyer taking the wallet's listing — counts for
//!   nothing, because the seller does not sign it. The listing already
//!   counted when the wallet made it;
//! - ACCEPTING an offer is signed by the seller, so it still counts, as
//!   `nft_sale`; a purchase is signed by the buyer and counts as `nft_buy`.
//!
//! Each qualifying tx lands in exactly ONE [`Kind`], the first that matches in
//! the enum's declaration order — see [`Kind`] for the precedence and why.
//!
//! # What this cannot see
//!
//! - A spend of a script output created BEFORE the window: the sieve finds
//!   outputs by the wallet's credential, and an input is only an outref, so
//!   the order or listing it consumes is known only if this window created
//!   it. The wallet-signed cancel of a pre-window order (or delist of a
//!   pre-window listing) counts only if market-ledger has the event or the
//!   tx also pays an allow-listed script.
//! - Scripts named only in the witness set or via reference inputs — the
//!   count reads output addresses, not witnesses.
//! - A wallet that signs with a key the scan never saw on one of its outputs:
//!   a payment key is learned only from a window output carrying the
//!   wallet's stake credential, so a key that received nothing in the window
//!   (or sits at an enterprise address) is unknown. Its txs count only if the
//!   stake key also signed (delegation, withdrawals).
//! - Script-payment wallets (native multisig, smart wallets): their spends are
//!   authorised by a script, whose co-signers' keys are not the wallet's
//!   credentials, so they read as unsigned unless the stake key signs.
//! - Somebody else's key on an output that borrows the wallet's stake
//!   credential (a "franken address") would be read as the wallet's key.
//!   Anyone can build such an address; it is rare and only ever inflates.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use market_ledger_wire::EventKind;
use serde::Serialize;

use crate::market::MarketFact;
use crate::scan::FoundTx;

#[rustfmt::skip]
mod vendored;
use vendored::VENDORED;

/// What an allow-listed contract is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScriptRole {
    /// A DEX order, request, pool or book contract.
    Dex,
    /// An NFT marketplace sale or offer contract.
    Marketplace,
}

impl ScriptRole {
    /// The kind a tx earns from touching this contract alone, with no
    /// market-ledger event to say more.
    fn kind(self) -> Kind {
        match self {
            ScriptRole::Dex => Kind::Dex,
            ScriptRole::Marketplace => Kind::OtherMarket,
        }
    }
}

/// Which kind of qualifying transaction — declared in PRECEDENCE order.
///
/// A tx matching several counts once, in the first that matches:
///
/// 1. `NftBuy` / `NftSale` — a market-ledger SETTLEMENT (`sold`,
///    `offer_accepted`, `collection_offer_accepted`). Money moved; this is
///    the strongest fact a tx can carry, and a tx that both settles and lists
///    is first a trade. Buy versus sale is the ledger's `buyer_stake` /
///    `seller_stake` against the wallet, else whether the wallet received the
///    traded asset.
/// 2. `Listing` — `listed`, `price_change`, `delisted`.
/// 3. `Offer` — `offer_created`, `offer_updated`, `offer_cancelled`.
/// 4. `Dex` — an allow-listed DEX contract was touched. After the ledger
///    kinds because the ledger names a marketplace tx precisely, while a
///    script hit is coarser.
/// 5. `OtherMarket` — a marketplace contract touched with no ledger event to
///    name it, or a ledger kind newer than this binary. The catch-all, so it
///    is last.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    NftBuy,
    NftSale,
    Listing,
    Offer,
    Dex,
    OtherMarket,
}

impl Kind {
    /// The kind a market-ledger row earns, from the wallet's side of it.
    fn of_fact(fact: &MarketFact, wallet: &Wallet<'_>, received: &HashSet<(&str, &str)>) -> Kind {
        let Some(kind) = fact.kind else {
            return Kind::OtherMarket;
        };
        match kind {
            EventKind::Sold | EventKind::OfferAccepted | EventKind::CollectionOfferAccepted => {
                if wallet.is(fact.buyer_stake.as_deref()) {
                    Kind::NftBuy
                } else if wallet.is(fact.seller_stake.as_deref()) {
                    Kind::NftSale
                } else if received.contains(&(fact.policy.as_str(), fact.name_hex.as_str())) {
                    // No stake on the row: the side that ended up holding the
                    // asset is the buyer.
                    Kind::NftBuy
                } else {
                    Kind::NftSale
                }
            }
            EventKind::Listed | EventKind::PriceChange | EventKind::Delisted => Kind::Listing,
            EventKind::OfferCreated | EventKind::OfferUpdated | EventKind::OfferCancelled => {
                Kind::Offer
            }
        }
    }
}

/// The wallet being counted, by its bech32 stake address.
pub struct Wallet<'a> {
    pub stake: &'a str,
}

impl Wallet<'_> {
    fn is(&self, stake: Option<&str>) -> bool {
        stake.is_some_and(|s| s.eq_ignore_ascii_case(self.stake))
    }
}

/// Per-kind counts — every key always present, zero included, so a consumer
/// reads a fixed shape rather than probing for absent keys.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct ByKind {
    pub dex: u32,
    pub nft_buy: u32,
    pub nft_sale: u32,
    pub listing: u32,
    pub offer: u32,
    pub other_market: u32,
}

impl ByKind {
    fn add(&mut self, kind: Kind) {
        let slot = match kind {
            Kind::Dex => &mut self.dex,
            Kind::NftBuy => &mut self.nft_buy,
            Kind::NftSale => &mut self.nft_sale,
            Kind::Listing => &mut self.listing,
            Kind::Offer => &mut self.offer,
            Kind::OtherMarket => &mut self.other_market,
        };
        *slot += 1;
    }
}

/// One wallet's tally.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    pub qualifying_txs: u32,
    pub by_kind: ByKind,
}

/// Who signed a transaction, from the wallet's point of view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signer {
    /// A vkey witness belongs to one of the wallet's own key hashes.
    Wallet,
    /// Nobody the wallet is known to be — a batcher, a buyer, a sender.
    Other,
}

impl Signer {
    /// Read off a tx's witness key hashes against the wallet's keys.
    fn of(signers: &[[u8; 28]], own: &HashSet<[u8; 28]>) -> Signer {
        if signers.iter().any(|k| own.contains(k)) {
            Signer::Wallet
        } else {
            Signer::Other
        }
    }
}

/// What the decision needs from one found transaction.
#[derive(Debug, Clone)]
pub struct Evidence {
    pub hash: [u8; 32],
    pub slot: u64,
    pub signer: Signer,
    /// Script payment credentials this tx paid to or spent from.
    pub touched: Vec<[u8; 28]>,
    /// `(policy, name_hex)` of every asset that arrived at the wallet.
    pub received: Vec<(String, String)>,
}

/// One wallet's found transactions → one [`Evidence`] each, in chain order.
///
/// `creds` is the target's own credentials — for a stake target, its stake
/// key hash. The wallet's KEYS are those plus every payment key hash seen on
/// one of its outputs anywhere in `found` (base addresses carrying its stake
/// credential), gathered over the whole window first so a key first seen
/// late still recognises an earlier signature.
///
/// Walks forward tracking the wallet's own SCRIPT outputs, so a later spend
/// of one (an order filled or cancelled, a listing bought or pulled) records
/// the contract it came out of. Only outputs this scan saw can be recognised;
/// see the module docs.
pub fn evidence(found: &[FoundTx], creds: &[[u8; 28]]) -> Vec<Evidence> {
    let own: HashSet<[u8; 28]> = creds
        .iter()
        .copied()
        .chain(
            found
                .iter()
                .flat_map(|t| &t.out_hits)
                .filter_map(|h| h.payment.and_then(crate::scan::Payment::key)),
        )
        .collect();
    let mut ordered: Vec<&FoundTx> = found.iter().collect();
    ordered.sort_by_key(|t| (t.slot, t.tx_idx));
    let mut held: HashMap<([u8; 32], u32), [u8; 28]> = HashMap::new();
    let mut seen: HashSet<[u8; 32]> = HashSet::new();
    let mut out = Vec::with_capacity(ordered.len());
    for tx in ordered {
        if !seen.insert(tx.hash) {
            continue;
        }
        let mut touched = tx.script_outputs.clone();
        for oref in &tx.inputs {
            if let Some(h) = held.remove(oref)
                && !touched.contains(&h)
            {
                touched.push(h);
            }
        }
        for h in &tx.out_hits {
            if let Some(script) = h.script() {
                held.insert((tx.hash, h.index), script);
            }
        }
        let received = tx
            .out_hits
            .iter()
            .flat_map(|h| &h.units)
            .map(|u| (u.policy.clone(), u.name_hex.clone()))
            .collect();
        out.push(Evidence {
            hash: tx.hash,
            slot: tx.slot,
            signer: Signer::of(&tx.signers, &own),
            touched,
            received,
        });
    }
    out
}

/// THE DECISION: does this tx qualify, and as what?
///
/// `facts` is market-ledger's rows for this tx hash (empty when it has none).
/// Returns the first matching kind by [`Kind`]'s precedence, or `None` for a
/// tx the wallet did not sign, or that is neither an allow-listed contract
/// interaction nor a market event.
pub fn decide(
    ev: &Evidence,
    facts: &[MarketFact],
    wallet: &Wallet<'_>,
    allow: &HashMap<[u8; 28], ScriptRole>,
) -> Option<Kind> {
    match ev.signer {
        Signer::Wallet => {}
        Signer::Other => return None,
    }
    let received: HashSet<(&str, &str)> = ev
        .received
        .iter()
        .map(|(p, n)| (p.as_str(), n.as_str()))
        .collect();
    let from_market = facts.iter().map(|f| Kind::of_fact(f, wallet, &received));
    let from_scripts = ev
        .touched
        .iter()
        .filter_map(|h| allow.get(h))
        .map(|role| role.kind());
    from_market.chain(from_scripts).min()
}

/// Count one wallet's qualifying transactions at or after `from_slot`.
pub fn tally(
    evidence: &[Evidence],
    facts: &HashMap<String, Vec<MarketFact>>,
    wallet: &Wallet<'_>,
    from_slot: u64,
    allow: &HashMap<[u8; 28], ScriptRole>,
) -> Tally {
    let mut t = Tally::default();
    for ev in evidence.iter().filter(|e| e.slot >= from_slot) {
        let rows = facts
            .get(&hex::encode(ev.hash))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        if let Some(kind) = decide(ev, rows, wallet, allow) {
            t.qualifying_txs += 1;
            t.by_kind.add(kind);
        }
    }
    t
}

/// THE ALLOW-LIST: script payment credential → what it is.
///
/// Built once from two sources, the shared one first:
///
/// 1. `mitos-dex-decode`'s venue table ([`mitos_dex_decode::venue::SITES`]) —
///    every DEX contract this workspace already folds trades over. Keyed by
///    credential, or by a full address whose payment credential is taken
///    here. Stake-keyed sites (SaturnSwap's escrows) are skipped: a stake
///    credential is not what an output PAYS, and the exchange contract they
///    belong to is credential-keyed already.
/// 2. `vendored::VENDORED` — the address registry's DEX and marketplace
///    contracts, with its source and date in that module's docs.
pub fn allow_list() -> &'static HashMap<[u8; 28], ScriptRole> {
    static LIST: LazyLock<HashMap<[u8; 28], ScriptRole>> = LazyLock::new(build_allow_list);
    &LIST
}

fn build_allow_list() -> HashMap<[u8; 28], ScriptRole> {
    use mitos_dex_decode::venue::{SITES, SiteKey};
    let mut list = HashMap::new();
    for site in SITES {
        let cred = match site.key {
            SiteKey::Cred(c) => Some(c),
            SiteKey::Address(a) => address_payment_cred(a),
            SiteKey::Stake(_) => None,
        };
        if let Some(c) = cred {
            list.entry(c).or_insert(ScriptRole::Dex);
        }
    }
    for (hex_cred, role, _label) in VENDORED {
        let mut c = [0u8; 28];
        // Pinned by `every_vendored_hash_is_28_bytes_of_hex`.
        if hex::decode_to_slice(hex_cred, &mut c).is_ok() {
            list.entry(c).or_insert(*role);
        }
    }
    list
}

fn address_payment_cred(addr: &str) -> Option<[u8; 28]> {
    use pallas_addresses::{Address, ShelleyPaymentPart};
    match Address::from_bech32(addr).ok()? {
        Address::Shelley(sh) => match sh.payment() {
            ShelleyPaymentPart::Script(h) | ShelleyPaymentPart::Key(h) => {
                h.as_slice().try_into().ok()
            }
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WALLET: &str = "stake1u9af4pdvysr7ysqm3n0l2j2slkzlrvkz8ks8gn8mwy77rrsawvqey";
    const OTHER: &str = "stake1uxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
    const DEX: [u8; 28] = [0xd1; 28];
    const MARKET: [u8; 28] = [0xa1; 28];
    const UNKNOWN: [u8; 28] = [0x99; 28];

    fn allow() -> HashMap<[u8; 28], ScriptRole> {
        HashMap::from([(DEX, ScriptRole::Dex), (MARKET, ScriptRole::Marketplace)])
    }

    fn ev(touched: &[[u8; 28]]) -> Evidence {
        Evidence {
            hash: [7; 32],
            slot: 100,
            signer: Signer::Wallet,
            touched: touched.to_vec(),
            received: Vec::new(),
        }
    }

    fn fact(kind: EventKind) -> MarketFact {
        MarketFact {
            kind: Some(kind),
            buyer_stake: None,
            seller_stake: None,
            policy: "pol".into(),
            name_hex: "01".into(),
        }
    }

    fn wallet() -> Wallet<'static> {
        Wallet { stake: WALLET }
    }

    #[test]
    fn an_allow_listed_dex_script_counts() {
        assert_eq!(
            decide(&ev(&[DEX]), &[], &wallet(), &allow()),
            Some(Kind::Dex)
        );
    }

    #[test]
    fn a_marketplace_script_without_a_ledger_event_is_other_market() {
        assert_eq!(
            decide(&ev(&[MARKET]), &[], &wallet(), &allow()),
            Some(Kind::OtherMarket)
        );
    }

    /// Unknown contracts and plain transfers count for nothing.
    #[test]
    fn an_unknown_script_does_not_count() {
        assert_eq!(decide(&ev(&[UNKNOWN]), &[], &wallet(), &allow()), None);
        assert_eq!(decide(&ev(&[]), &[], &wallet(), &allow()), None);
    }

    #[test]
    fn a_market_event_counts_with_no_script_hit() {
        assert_eq!(
            decide(&ev(&[]), &[fact(EventKind::Listed)], &wallet(), &allow()),
            Some(Kind::Listing)
        );
        assert_eq!(
            decide(
                &ev(&[]),
                &[fact(EventKind::OfferCancelled)],
                &wallet(),
                &allow()
            ),
            Some(Kind::Offer)
        );
        assert_eq!(
            decide(
                &ev(&[]),
                &[fact(EventKind::PriceChange)],
                &wallet(),
                &allow()
            ),
            Some(Kind::Listing)
        );
    }

    /// A ledger kind this binary has never heard of is still a marketplace
    /// event — counted, in the catch-all.
    #[test]
    fn an_unrecognised_ledger_kind_is_other_market() {
        let mut f = fact(EventKind::Sold);
        f.kind = None;
        assert_eq!(
            decide(&ev(&[]), &[f], &wallet(), &allow()),
            Some(Kind::OtherMarket)
        );
    }

    /// One tx, one count — however many reasons it has.
    #[test]
    fn a_tx_matching_both_counts_once() {
        let e = ev(&[DEX, MARKET]);
        let facts: HashMap<String, Vec<MarketFact>> = HashMap::from([(
            hex::encode(e.hash),
            vec![fact(EventKind::Listed), fact(EventKind::OfferCreated)],
        )]);
        let t = tally(&[e], &facts, &wallet(), 0, &allow());
        assert_eq!(t.qualifying_txs, 1);
        assert_eq!(
            t.by_kind,
            ByKind {
                listing: 1,
                ..ByKind::default()
            },
            "listing outranks offer, DEX and the bare marketplace script"
        );
    }

    #[test]
    fn precedence_is_settlement_listing_offer_dex_other() {
        let d = |facts: &[MarketFact], touched: &[[u8; 28]]| {
            decide(&ev(touched), facts, &wallet(), &allow())
        };
        assert_eq!(
            d(&[fact(EventKind::Listed), fact(EventKind::Sold)], &[DEX]),
            Some(Kind::NftSale),
            "a settlement beats a listing in the same tx"
        );
        assert_eq!(
            d(
                &[fact(EventKind::OfferCreated), fact(EventKind::Listed)],
                &[]
            ),
            Some(Kind::Listing)
        );
        assert_eq!(
            d(&[fact(EventKind::OfferCreated)], &[DEX]),
            Some(Kind::Offer)
        );
        assert_eq!(d(&[], &[MARKET, DEX]), Some(Kind::Dex));
        let mut ordered = vec![
            Kind::OtherMarket,
            Kind::Dex,
            Kind::Offer,
            Kind::Listing,
            Kind::NftSale,
            Kind::NftBuy,
        ];
        ordered.sort();
        assert_eq!(
            ordered,
            [
                Kind::NftBuy,
                Kind::NftSale,
                Kind::Listing,
                Kind::Offer,
                Kind::Dex,
                Kind::OtherMarket
            ]
        );
    }

    /// Buy versus sale: the ledger's stakes first, then who got the asset.
    #[test]
    fn a_settlement_reads_from_the_wallets_side() {
        let mut bought = fact(EventKind::Sold);
        bought.buyer_stake = Some(WALLET.into());
        bought.seller_stake = Some(OTHER.into());
        assert_eq!(
            decide(&ev(&[]), &[bought], &wallet(), &allow()),
            Some(Kind::NftBuy)
        );

        let mut sold = fact(EventKind::OfferAccepted);
        sold.buyer_stake = Some(OTHER.into());
        sold.seller_stake = Some(WALLET.into());
        assert_eq!(
            decide(&ev(&[]), &[sold], &wallet(), &allow()),
            Some(Kind::NftSale)
        );

        // No stakes on the row: the wallet received the asset, so it bought.
        let mut e = ev(&[]);
        e.received = vec![("pol".into(), "01".into())];
        assert_eq!(
            decide(
                &e,
                &[fact(EventKind::CollectionOfferAccepted)],
                &wallet(),
                &allow()
            ),
            Some(Kind::NftBuy)
        );
        assert_eq!(
            decide(&ev(&[]), &[fact(EventKind::Sold)], &wallet(), &allow()),
            Some(Kind::NftSale)
        );
    }

    #[test]
    fn the_window_floor_is_respected() {
        let e = ev(&[DEX]);
        assert_eq!(
            tally(
                std::slice::from_ref(&e),
                &HashMap::new(),
                &wallet(),
                100,
                &allow()
            )
            .qualifying_txs,
            1
        );
        assert_eq!(
            tally(&[e], &HashMap::new(), &wallet(), 101, &allow()).qualifying_txs,
            0
        );
    }

    // ── signed-by-the-wallet ────────────────────────────────────────────
    use crate::scan::{AssetUnit, OutHit, Payment};

    /// The target's stake key hash — its only credential as a stake target.
    const STAKE_KEY: [u8; 28] = [0x5a; 28];
    /// A payment key of the wallet's, learned from its own outputs.
    const PAY_KEY: [u8; 28] = [0x9a; 28];
    const BATCHER: [u8; 28] = [0xba; 28];
    const BUYER: [u8; 28] = [0xbb; 28];

    fn out(index: u32, payment: Payment, units: &[(&str, &str)]) -> OutHit {
        OutHit {
            index,
            lovelace: 2_000_000,
            assets: units.len() as u32,
            units: units
                .iter()
                .map(|(p, n)| AssetUnit {
                    policy: (*p).into(),
                    name_hex: (*n).into(),
                    quantity: 1,
                })
                .collect(),
            payment: Some(payment),
        }
    }

    /// One found tx. `script_outputs` are every script its outputs pay.
    struct Tx {
        id: u8,
        slot: u64,
        out_hits: Vec<OutHit>,
        inputs: Vec<([u8; 32], u32)>,
        script_outputs: Vec<[u8; 28]>,
        signers: Vec<[u8; 28]>,
    }

    impl Tx {
        fn found(self) -> FoundTx {
            FoundTx {
                target_idx: 0,
                slot: self.slot,
                tx_idx: 0,
                hash: [self.id; 32],
                total_outputs: self.out_hits.len() as u32,
                out_hits: self.out_hits,
                inputs: self.inputs,
                other_outputs: Vec::new(),
                minted: Vec::new(),
                script_outputs: self.script_outputs,
                signers: self.signers,
            }
        }
    }

    fn count(found: Vec<FoundTx>, facts: &[(u8, MarketFact)]) -> Tally {
        let mut by_tx: HashMap<String, Vec<MarketFact>> = HashMap::new();
        for (id, f) in facts {
            by_tx
                .entry(hex::encode([*id; 32]))
                .or_default()
                .push(f.clone());
        }
        let evs = evidence(&found, &[STAKE_KEY]);
        tally(&evs, &by_tx, &wallet(), 0, &allow())
    }

    /// The wallet places a DEX order: pays the order contract under its own
    /// stake, change back to its payment key, signed by that key.
    fn order() -> Tx {
        Tx {
            id: 1,
            slot: 10,
            out_hits: vec![
                out(0, Payment::Script(DEX), &[]),
                out(1, Payment::Key(PAY_KEY), &[]),
            ],
            inputs: vec![([0xee; 32], 0)],
            script_outputs: vec![DEX],
            signers: vec![PAY_KEY],
        }
    }

    #[test]
    fn an_unsigned_tx_never_qualifies() {
        let mut e = ev(&[DEX]);
        e.signer = Signer::Other;
        assert_eq!(
            decide(&e, &[fact(EventKind::Sold)], &wallet(), &allow()),
            None
        );
    }

    #[test]
    fn an_order_signed_by_the_wallet_counts() {
        let t = count(vec![order().found()], &[]);
        assert_eq!(t.qualifying_txs, 1);
        assert_eq!(t.by_kind.dex, 1);
    }

    /// ONE COUNT PER SWAP. The batcher's fill spends the wallet's order,
    /// pays the wallet and touches the pool — and the batcher signs it.
    #[test]
    fn the_batchers_fill_does_not_count() {
        let fill = Tx {
            id: 2,
            slot: 20,
            out_hits: vec![out(0, Payment::Key(PAY_KEY), &[("tok", "aa")])],
            inputs: vec![([1; 32], 0)],
            script_outputs: vec![DEX],
            signers: vec![BATCHER],
        };
        let t = count(vec![order().found(), fill.found()], &[]);
        assert_eq!(t.qualifying_txs, 1, "the order, not the fill");
        assert_eq!(t.by_kind.dex, 1);
    }

    /// A buyer takes the wallet's listing. The seller does not sign that
    /// tx, so it does not count — the listing already did.
    #[test]
    fn a_passive_listing_sale_does_not_count() {
        let list = Tx {
            id: 3,
            slot: 10,
            out_hits: vec![
                out(0, Payment::Script(MARKET), &[("pol", "01")]),
                out(1, Payment::Key(PAY_KEY), &[]),
            ],
            inputs: vec![([0xee; 32], 1)],
            script_outputs: vec![MARKET],
            signers: vec![PAY_KEY],
        };
        let sale = Tx {
            id: 4,
            slot: 20,
            out_hits: vec![out(0, Payment::Key(PAY_KEY), &[])],
            inputs: vec![([3; 32], 0)],
            script_outputs: Vec::new(),
            signers: vec![BUYER],
        };
        let mut listed = fact(EventKind::Listed);
        listed.seller_stake = Some(WALLET.into());
        let mut sold = fact(EventKind::Sold);
        sold.seller_stake = Some(WALLET.into());
        sold.buyer_stake = Some(OTHER.into());
        let t = count(vec![list.found(), sale.found()], &[(3, listed), (4, sold)]);
        assert_eq!(t.qualifying_txs, 1);
        assert_eq!(
            t.by_kind,
            ByKind {
                listing: 1,
                ..ByKind::default()
            }
        );
    }

    /// Accepting an offer is the SELLER's signature — still a sale.
    #[test]
    fn an_accepted_offer_counts_as_a_sale() {
        let accept = Tx {
            id: 5,
            slot: 10,
            out_hits: vec![out(0, Payment::Key(PAY_KEY), &[])],
            inputs: vec![([0xee; 32], 2)],
            script_outputs: Vec::new(),
            signers: vec![PAY_KEY, BUYER],
        };
        let mut accepted = fact(EventKind::OfferAccepted);
        accepted.seller_stake = Some(WALLET.into());
        accepted.buyer_stake = Some(OTHER.into());
        let t = count(vec![accept.found()], &[(5, accepted)]);
        assert_eq!(t.qualifying_txs, 1);
        assert_eq!(t.by_kind.nft_sale, 1);
    }

    /// Signed by the STAKE key alone (a delegation riding along with a
    /// listing), from a payment key the scan never saw on an output.
    #[test]
    fn a_tx_signed_only_by_the_stake_key_counts() {
        let delegate_and_list = Tx {
            id: 6,
            slot: 10,
            out_hits: vec![out(0, Payment::Script(MARKET), &[("pol", "02")])],
            inputs: vec![([0xee; 32], 3)],
            script_outputs: vec![MARKET],
            signers: vec![[0x77; 28], STAKE_KEY],
        };
        let t = count(
            vec![delegate_and_list.found()],
            &[(6, fact(EventKind::Listed))],
        );
        assert_eq!(t.qualifying_txs, 1);
        assert_eq!(t.by_kind.listing, 1);
    }

    /// The spend side: an order the wallet placed in this window, later
    /// cancelled, records the contract it came out of even though nothing in
    /// the spending tx pays that contract. The payment key is learned from
    /// the CANCEL's change output, i.e. after the order — the whole window is
    /// gathered first, so the earlier signature is still recognised.
    #[test]
    fn spending_a_held_script_output_touches_that_script() {
        let place = Tx {
            id: 1,
            slot: 10,
            out_hits: vec![out(0, Payment::Script(DEX), &[])],
            inputs: Vec::new(),
            script_outputs: vec![DEX],
            signers: vec![PAY_KEY],
        };
        let cancel = Tx {
            id: 2,
            slot: 20,
            out_hits: vec![out(0, Payment::Key(PAY_KEY), &[])],
            inputs: vec![([1; 32], 0)],
            script_outputs: Vec::new(),
            signers: vec![PAY_KEY],
        };
        // Out of order on purpose: workers scan chunks out of order.
        let evs = evidence(&[cancel.found(), place.found()], &[STAKE_KEY]);
        assert_eq!(evs.len(), 2);
        assert_eq!(evs[1].hash, [2; 32]);
        assert_eq!(evs[1].touched, vec![DEX]);
        assert!(evs.iter().all(|e| e.signer == Signer::Wallet));
        let t = tally(&evs, &HashMap::new(), &wallet(), 0, &allow());
        assert_eq!(t.qualifying_txs, 2);
        assert_eq!(t.by_kind.dex, 2);
    }

    #[test]
    fn every_vendored_hash_is_28_bytes_of_hex() {
        for (h, _, label) in VENDORED {
            let mut c = [0u8; 28];
            assert!(
                hex::decode_to_slice(h, &mut c).is_ok(),
                "{label}: {h} is not 28 bytes of hex"
            );
        }
    }

    /// A contract filed as both would silently take whichever was inserted
    /// first. Nothing does today; this keeps it that way.
    #[test]
    fn no_contract_is_both_dex_and_marketplace() {
        let mut roles: HashMap<&str, ScriptRole> = HashMap::new();
        for (h, role, label) in VENDORED {
            if let Some(prev) = roles.insert(h, *role) {
                assert_eq!(prev, *role, "{label}: {h} filed under two roles");
            }
        }
        let list = allow_list();
        for (h, role, label) in VENDORED {
            let mut c = [0u8; 28];
            hex::decode_to_slice(h, &mut c).expect("hex");
            assert_eq!(
                list.get(&c),
                Some(role),
                "{label}: {h} conflicts with the venue table"
            );
        }
    }

    /// Every DEX contract the shared venue table names is on the list — the
    /// reason to build from it rather than copy it.
    #[test]
    fn the_venue_table_feeds_the_allow_list() {
        use mitos_dex_decode::venue::{SITES, SiteKey};
        let list = allow_list();
        for site in SITES {
            match site.key {
                SiteKey::Cred(c) => {
                    assert_eq!(list.get(&c), Some(&ScriptRole::Dex), "{}", site.venue)
                }
                SiteKey::Address(a) => {
                    let c = address_payment_cred(a)
                        .unwrap_or_else(|| panic!("{} address {a} must parse", site.venue));
                    assert_eq!(list.get(&c), Some(&ScriptRole::Dex), "{}", site.venue);
                }
                SiteKey::Stake(_) => {}
            }
        }
    }

    /// The README quotes the list's size; this is where the number comes
    /// from, and a floor so a broken build of the table cannot pass quietly.
    #[test]
    fn the_allow_list_covers_both_roles() {
        let list = allow_list();
        let dex = list.values().filter(|r| **r == ScriptRole::Dex).count();
        let market = list
            .values()
            .filter(|r| **r == ScriptRole::Marketplace)
            .count();
        eprintln!(
            "allow-list: {} contracts ({dex} DEX, {market} marketplace)",
            list.len()
        );
        assert!(dex >= 70, "{dex} DEX contracts");
        assert!(market >= 7, "{market} marketplace contracts");
    }

    /// The vendored jpg.store hashes really are the payment credentials of
    /// the addresses `mitos-marketplace-decode` matches on.
    #[test]
    fn jpg_hashes_match_the_decode_crates_addresses() {
        let v1 = "addr1zxgx3far7qygq0k6epa0zcvcvrevmn0ypsnfsue94nsn3tvpw288a4x0xf8pxgcntelxmyclq83s0ykeehchz2wtspks905plm";
        let v3 = "addr1w8rjw3pawl0kelu4mj3c8x20fsczf5pl744s9mxz9v8n7eg0fcr8k";
        let offer_v2 = "addr1xxgx3far7qygq0k6epa0zcvcvrevmn0ypsnfsue94nsn3tfvjel5h55fgjcxgchp830r7h2l5msrlpt8262r3nvr8eks2utwdd";
        assert_eq!(
            address_payment_cred(v1).map(hex::encode).as_deref(),
            Some("9068a7a3f008803edac87af1619860f2cdcde40c26987325ace138ad")
        );
        assert_eq!(
            address_payment_cred(offer_v2).map(hex::encode).as_deref(),
            Some("9068a7a3f008803edac87af1619860f2cdcde40c26987325ace138ad")
        );
        assert_eq!(
            address_payment_cred(v3).map(hex::encode).as_deref(),
            Some("c727443d77df6cff95dca383994f4c3024d03ff56b02ecc22b0f3f65")
        );
    }
}
