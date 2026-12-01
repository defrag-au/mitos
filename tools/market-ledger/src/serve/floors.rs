//! A book's floor over a window, replayed from the events the ledger already keeps.
//!
//! Nothing records a floor. A floor at a past moment is a function of the listings open at that
//! moment, and those are a function of the `listed`, `price_change`, `delisted` and `sold` rows
//! in `market_events` — so the question "how high did this collection's floor stand in the last
//! fortnight" is answered by replaying them, not by sampling and storing an answer in advance.
//!
//! The replay runs **backwards from the live book**. Forwards would need the book as it stood
//! at the window's start, which is exactly what is not known: a listing made a year ago and
//! never touched is in it, and so the start is the whole of history. Backwards starts from the
//! `listings` projection — the open book as it is now, which the ledger maintains at tip — and
//! undoes each event in turn: a listing that was made is taken out, one that was taken down or
//! sold is put back at what it asked, a price that changed goes back to what it was.
//!
//! This module is the replay alone, with no database in it; `query::fetch_floor_peaks` gathers
//! what it replays.

use std::collections::{BTreeMap, HashMap};

use market_ledger_wire::PriceBasis;

/// The `venue` a Wayup listing or event carries.
const WAYUP_VENUE: &str = "wayup";

/// What a listing asking `ask` on `venue` is priced at in `basis`.
///
/// A floor in buyer prices cannot be worked out from a floor in asks by whoever reads it: a
/// book is listings on two venues that charge differently, so its cheapest-to-buy listing is
/// not always its lowest ask, and a peak is a floor at some past moment nobody else can see.
/// So the fee is folded here, a listing at a time, before any floor is taken. Wayup's is its
/// script's (`row::wayup_fee`); jpg.store's is inside the ask.
///
/// A seller whose fee Wayup waives is priced with it all the same: the waiver is Wayup's
/// co-signature at the sale and leaves nothing on the listing to tell it by.
pub fn priced(basis: PriceBasis, venue: &str, ask: u64) -> u64 {
    match (basis, venue) {
        (PriceBasis::Buyer, WAYUP_VENUE) => ask + crate::row::wayup_fee(ask),
        (PriceBasis::Buyer, _) | (PriceBasis::Ask, _) => ask,
    }
}

/// One thing that happened to an asset's listing, as its undoing: what the asset asked just
/// before. Newest first is the order a replay takes them in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undo {
    pub slot: u64,
    /// The asset, by whatever names it within its policy (`asset_name_hex`).
    pub asset: String,
    /// The asset's ask just before the event: `None` when it was not listed — the event is the
    /// listing being made — or when what it asked cannot be read.
    pub before: Option<u64>,
}

/// Priced asks, counted by price: a book's floor is its first key.
#[derive(Debug, Default)]
struct Asks(BTreeMap<u64, u32>);

impl Asks {
    fn add(&mut self, price: u64) {
        *self.0.entry(price).or_default() += 1;
    }

    fn remove(&mut self, price: u64) {
        if let Some(count) = self.0.get_mut(&price) {
            *count -= 1;
            if *count == 0 {
                self.0.remove(&price);
            }
        }
    }

    fn floor(&self) -> Option<u64> {
        self.0.keys().next().copied()
    }
}

/// The highest a book's floor stood across a window: `book` is each priced asset's ask now, and
/// `undos` everything that happened to it in the window, **newest first**.
///
/// The floor is read once a slot, after every event of that slot is undone — so it is the floor
/// the book actually stood at between two blocks, never a state that existed only part-way
/// through one (a bulk relisting takes the cheap listings down and puts them back in one
/// transaction; the moment between is not a floor anyone could have bought at).
///
/// `None` when nothing priced was listed at any point.
pub fn peak(book: &HashMap<String, u64>, undos: &[Undo]) -> Option<u64> {
    let mut state = book.clone();
    let mut asks = Asks::default();
    for price in state.values() {
        asks.add(*price);
    }
    let mut peak = asks.floor();
    let mut at = 0;
    while at < undos.len() {
        let slot = undos[at].slot;
        while at < undos.len() && undos[at].slot == slot {
            let undo = &undos[at];
            if let Some(price) = state.remove(&undo.asset) {
                asks.remove(price);
            }
            if let Some(price) = undo.before {
                state.insert(undo.asset.clone(), price);
                asks.add(price);
            }
            at += 1;
        }
        // `Option`'s order puts `None` below every `Some`: an empty book never beats a floor.
        peak = peak.max(asks.floor());
    }
    peak
}

#[cfg(test)]
mod tests {
    use super::*;

    fn book(asks: &[(&str, u64)]) -> HashMap<String, u64> {
        asks.iter().map(|(a, p)| (a.to_string(), *p)).collect()
    }

    fn undo(slot: u64, asset: &str, before: Option<u64>) -> Undo {
        Undo {
            slot,
            asset: asset.into(),
            before,
        }
    }

    #[test]
    fn a_buyer_pays_wayups_fee_on_top_and_jpgs_inside() {
        const ADA: u64 = 1_000_000;
        // The listings reported against Wayup's own page: 9, 23 and 24 asked; 10, 24, 25 shown.
        for (ask, shown) in [(9, 10), (23, 24), (24, 25), (98, 100)] {
            assert_eq!(priced(PriceBasis::Buyer, "wayup", ask * ADA), shown * ADA);
            assert_eq!(priced(PriceBasis::Ask, "wayup", ask * ADA), ask * ADA);
            assert_eq!(priced(PriceBasis::Buyer, "jpg", ask * ADA), ask * ADA);
        }
    }

    #[test]
    fn a_book_nothing_happened_to_peaked_where_it_stands() {
        assert_eq!(peak(&book(&[("a", 50), ("b", 30)]), &[]), Some(30));
        assert_eq!(peak(&book(&[]), &[]), None);
    }

    #[test]
    fn a_dump_listed_under_the_floor_does_not_lower_the_peak() {
        // The floor was 45. Then, at slot 200, someone listed at 12: the floor is 12 now, and
        // it stood at 45 before.
        let now = book(&[("a", 50), ("b", 45), ("dump", 12)]);
        let undos = [undo(200, "dump", None)];
        assert_eq!(peak(&now, &undos), Some(45));
    }

    #[test]
    fn a_sweep_that_has_since_been_undercut_still_counts() {
        // Slot 100: the cheap listing is bought (it asked 20), lifting the floor to 41.
        // Slot 300: another is listed at 15. The floor is 15 now; it stood at 41 in between.
        let now = book(&[("a", 41), ("late", 15)]);
        let undos = [undo(300, "late", None), undo(100, "cheap", Some(20))];
        assert_eq!(peak(&now, &undos), Some(41));
    }

    #[test]
    fn a_price_cut_is_undone_to_what_it_asked_before() {
        // The only listing was cut from 60 to 25 at slot 150.
        let now = book(&[("a", 25)]);
        assert_eq!(peak(&now, &[undo(150, "a", Some(60))]), Some(60));
    }

    #[test]
    fn a_book_that_was_empty_and_is_listed_now_peaks_at_its_floor() {
        let now = book(&[("a", 70)]);
        // Before slot 90 nothing was listed: an empty book is no floor, not a high one.
        assert_eq!(peak(&now, &[undo(90, "a", None)]), Some(70));
    }

    #[test]
    fn a_book_that_emptied_keeps_the_floor_it_had() {
        // Nothing is listed now; the one listing, asking 44, sold at slot 120.
        assert_eq!(peak(&book(&[]), &[undo(120, "a", Some(44))]), Some(44));
    }

    #[test]
    fn a_state_inside_one_slot_is_not_a_floor() {
        // One transaction at slot 500 relists the two cheap ones: read event by event, the
        // book would pass through "only the 90 is listed". It never stood there.
        let now = book(&[("dear", 90), ("x", 21), ("y", 22)]);
        let undos = [
            undo(500, "x", None),
            undo(500, "y", None),
            undo(500, "x", Some(20)),
            undo(500, "y", Some(20)),
        ];
        assert_eq!(peak(&now, &undos), Some(21));
    }

    #[test]
    fn two_listings_at_one_price_are_two_asks() {
        // Both ask 30; one sells. The floor is still 30.
        let now = book(&[("a", 30), ("c", 80)]);
        let undos = [undo(10, "b", Some(30))];
        assert_eq!(peak(&now, &undos), Some(30));
        // And had the other sold too, the floor would have risen to 80 — which is now.
        assert_eq!(
            peak(&book(&[("c", 80)]), &[undo(20, "a", Some(30))]),
            Some(80)
        );
    }
}
