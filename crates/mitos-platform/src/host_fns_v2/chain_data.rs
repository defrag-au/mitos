//! v2 `chain-data` interface — proxies into the data plane.
//!
//! Extended over v1 with `read-tx` (full TX rollup) and
//! `datum-by-hash` (side-door for hash-only lookups). The
//! v2 WIT drops `decode-level` from `read-utxos` since the
//! returned shape is a fixed lean projection.

use crate::bindings_v2::{
    self, AssetEntry as WitAssetEntry, AssetId as WitAssetId, ChainDataHost,
    DatumKind as WitDatumKind, OutputRef as WitOutputRef, StakeCred as WitStakeCred,
    TypedDatum as WitTypedDatum, TypedOutput as WitTypedOutput, UtxoPage as WitUtxoPage,
};
use crate::host_fns_v2::HostStateV2;
use crate::host_fns_v2::scan_cache::ScanPage;
use pallas_primitives::PlutusData;

impl ChainDataHost for HostStateV2 {
    async fn read_utxos(
        &mut self,
        refs: Vec<WitOutputRef>,
    ) -> wasmtime::Result<Vec<(WitOutputRef, WitTypedOutput)>> {
        let dp_refs: Vec<mitos_data_plane::OutputRef> = refs
            .iter()
            .map(into_dp_ref_owned)
            .collect::<wasmtime::Result<Vec<_>>>()?;
        // `WithDatum`, not `Lean`: an output's datum is what says what the
        // output is FOR, and a cold-start walk that can see value arrive but
        // not the intent attached to it has to go back to the chain for the
        // one thing it came for. Costs an extra redb lookup per
        // HASH-referenced datum plus a CBOR pass; an output with no datum
        // costs nothing extra, which is the overwhelming majority.
        let pairs = self
            .data_plane
            .read_utxos(&dp_refs, mitos_data_plane::DecodeLevel::WithDatum)
            .await
            .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
        // Each output carries its own ref — the data plane
        // resolves from a UTxO map, so the result is neither in
        // `refs` order nor 1:1. Guests correlate via the ref.
        Ok(pairs
            .into_iter()
            .map(|(oref, out)| (from_dp_ref(oref), from_dp_output(out)))
            .collect())
    }

    async fn utxos_by_address(
        &mut self,
        address: String,
        after: Option<Vec<u8>>,
        limit: u32,
    ) -> wasmtime::Result<WitUtxoPage> {
        match after {
            Some(token) => self.resume_scan(&token, limit),
            None => {
                let dp = self.data_plane.clone();
                let refs = dp
                    .utxos_by_address(&address)
                    .await
                    .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
                let anchor = scan_anchor_slot(dp.as_ref()).await?;
                Ok(self.begin_scan(refs, anchor, limit))
            }
        }
    }

    async fn utxos_by_policy(
        &mut self,
        policy: Vec<u8>,
        after: Option<Vec<u8>>,
        limit: u32,
    ) -> wasmtime::Result<WitUtxoPage> {
        match after {
            Some(token) => self.resume_scan(&token, limit),
            None => {
                let dp = self.data_plane.clone();
                let refs = dp
                    .utxos_by_policy(&policy)
                    .await
                    .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
                let anchor = scan_anchor_slot(dp.as_ref()).await?;
                Ok(self.begin_scan(refs, anchor, limit))
            }
        }
    }

    async fn utxos_by_payment_cred(
        &mut self,
        cred: Vec<u8>,
        after: Option<Vec<u8>>,
        limit: u32,
    ) -> wasmtime::Result<WitUtxoPage> {
        match after {
            Some(token) => self.resume_scan(&token, limit),
            None => {
                let dp = self.data_plane.clone();
                let refs = dp
                    .utxos_by_payment_cred(&cred)
                    .await
                    .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
                let anchor = scan_anchor_slot(dp.as_ref()).await?;
                Ok(self.begin_scan(refs, anchor, limit))
            }
        }
    }

    async fn resolve_stake_for_payment_pkh(
        &mut self,
        pkh: Vec<u8>,
    ) -> wasmtime::Result<Option<WitStakeCred>> {
        let cred = self
            .data_plane
            .resolve_stake_for_payment_pkh(&pkh)
            .await
            .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
        Ok(cred.map(stake_cred_to_wit))
    }

    async fn read_output_datums(
        &mut self,
        refs: Vec<WitOutputRef>,
    ) -> wasmtime::Result<Vec<Option<WitTypedDatum>>> {
        let dp_refs: Vec<mitos_data_plane::OutputRef> = refs
            .iter()
            .map(into_dp_ref_owned)
            .collect::<wasmtime::Result<Vec<_>>>()?;
        let resolved = self
            .data_plane
            .read_output_datums(&dp_refs)
            .await
            .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
        Ok(resolved
            .into_iter()
            .map(|opt| opt.map(typed_datum_to_wit))
            .collect())
    }

    async fn tx_metadata(&mut self, tx_hash: Vec<u8>) -> wasmtime::Result<Option<Vec<u8>>> {
        let bytes: [u8; 32] = tx_hash
            .as_slice()
            .try_into()
            .map_err(|_| wasmtime::Error::msg("tx_hash must be 32 bytes"))?;
        self.data_plane
            .tx_metadata(&bytes)
            .await
            .map_err(|e| wasmtime::Error::msg(e.to_string()))
    }

    async fn datum_by_hash(&mut self, hash: Vec<u8>) -> wasmtime::Result<Option<Vec<u8>>> {
        let bytes: [u8; 32] = hash
            .as_slice()
            .try_into()
            .map_err(|_| wasmtime::Error::msg("datum hash must be 32 bytes"))?;
        // CIP-68 hash-only outputs and any reference-datum
        // resolution path lands here. The facade's
        // `datum_by_hash` delegates to `ChainDataPlane::
        // read_datum` and extracts `original_cbor` — what
        // modules actually want.
        self.data_plane
            .datum_by_hash(&bytes)
            .await
            .map_err(|e| wasmtime::Error::msg(e.to_string()))
    }

    async fn asset_state(
        &mut self,
        policy: Vec<u8>,
        asset_name: Vec<u8>,
    ) -> wasmtime::Result<Option<bindings_v2::AssetMintState>> {
        let state = self
            .data_plane
            .asset_state(&policy, &asset_name)
            .await
            .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
        Ok(state.map(asset_mint_state_to_wit))
    }

    async fn cip25_metadata(
        &mut self,
        policy: Vec<u8>,
        asset_name: Vec<u8>,
    ) -> wasmtime::Result<Option<bindings_v2::Cip25MetadataResult>> {
        let resolution = self
            .data_plane
            .cip25_metadata(&policy, &asset_name)
            .await
            .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
        Ok(resolution.map(|r| bindings_v2::Cip25MetadataResult {
            metadata_json: r.metadata_json,
            source_tx: r.source_tx,
        }))
    }

    async fn cip25_metadata_batch(
        &mut self,
        policy: Vec<u8>,
        asset_names: Vec<Vec<u8>>,
    ) -> wasmtime::Result<Vec<Option<bindings_v2::Cip25MetadataResult>>> {
        let resolutions = self
            .data_plane
            .cip25_metadata_batch(&policy, &asset_names)
            .await
            .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
        Ok(resolutions
            .into_iter()
            .map(|opt| {
                opt.map(|r| bindings_v2::Cip25MetadataResult {
                    metadata_json: r.metadata_json,
                    source_tx: r.source_tx,
                })
            })
            .collect())
    }

    /// Decode a CIP-68 reference-token datum. Host-side because the
    /// Plutus-CBOR → JSON walk is the entire cost of the scan (see the
    /// WIT doc on `decode-cip68-metadata`), and the module only needs
    /// the resulting string.
    async fn decode_cip68_metadata(
        &mut self,
        datum_cbor: Vec<u8>,
    ) -> wasmtime::Result<Option<bindings_v2::Cip68MetadataResult>> {
        Ok(
            decode_cip68_datum(&datum_cbor).map(|d| bindings_v2::Cip68MetadataResult {
                metadata_json: d.metadata_json,
                assets: d.assets,
                version: d.version,
                standard: match d.standard {
                    Cip68Standard::V1 => bindings_v2::Cip68Standard::V1,
                    Cip68Standard::V2 => bindings_v2::Cip68Standard::V2,
                },
            }),
        )
    }

    async fn read_tx(
        &mut self,
        tx_hash: Vec<u8>,
    ) -> wasmtime::Result<Option<bindings_v2::TxRecord>> {
        let bytes: [u8; 32] = tx_hash
            .as_slice()
            .try_into()
            .map_err(|_| wasmtime::Error::msg("tx_hash must be 32 bytes"))?;
        let phash = pallas_primitives::Hash::<32>::from(bytes);
        let record = self
            .data_plane
            .read_tx(&phash)
            .await
            .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
        Ok(record.map(tx_record_to_wit))
    }
}

/// Paged-scan helpers for the `utxos-by-*` host-fns. Kept off
/// the `ChainDataHost` impl so the WIT-trait block stays a thin
/// shim over these.
impl HostStateV2 {
    /// Materialise a fresh scan over `refs` and return its first
    /// page. `refs` is dolos's dump-all; the scan cache freezes +
    /// sorts it. The page is clamped to the adaptive sizer.
    fn begin_scan(
        &mut self,
        refs: Vec<mitos_data_plane::OutputRef>,
        anchor_slot: u64,
        limit: u32,
    ) -> WitUtxoPage {
        let clamp = self.adaptive.page_limit(limit);
        scan_page_to_wit(self.scan_cache.begin(refs, anchor_slot, clamp))
    }

    /// Continue a scan from a prior page's opaque token.
    fn resume_scan(&mut self, token: &[u8], limit: u32) -> wasmtime::Result<WitUtxoPage> {
        let clamp = self.adaptive.page_limit(limit);
        self.scan_cache
            .resume(token, clamp)
            .map(scan_page_to_wit)
            .map_err(|e| wasmtime::Error::msg(format!("paged utxo scan: {e}")))
    }
}

/// Tip slot to freeze a fresh scan as-of. dolos exposes the tip
/// as an O(1) cursor-table read, so this is cheap to take once
/// per scan-start.
async fn scan_anchor_slot(dp: &dyn crate::host_fns::DataPlaneFacade) -> wasmtime::Result<u64> {
    let tip = dp
        .tip()
        .await
        .map_err(|e| wasmtime::Error::msg(e.to_string()))?;
    Ok(tip.slot())
}

fn scan_page_to_wit(p: ScanPage) -> WitUtxoPage {
    WitUtxoPage {
        refs: p.refs.into_iter().map(from_dp_ref).collect(),
        anchor_slot: p.anchor_slot,
        next: p.next,
    }
}

fn asset_mint_state_to_wit(s: mitos_data_plane::AssetMintState) -> bindings_v2::AssetMintState {
    bindings_v2::AssetMintState {
        initial_tx: s.initial_tx.map(|h| h.to_vec()),
        initial_slot: s.initial_slot,
        mint_tx_count: s.mint_tx_count,
        metadata_tx: s.metadata_tx.map(|h| h.to_vec()),
    }
}

fn tx_record_to_wit(r: mitos_data_plane::TxRecord) -> bindings_v2::TxRecord {
    bindings_v2::TxRecord {
        tx_hash: r.tx_hash.as_ref().to_vec(),
        tx_idx: r.tx_idx,
        cursor: chain_point_to_wit(r.cursor),
        inputs: r.inputs.into_iter().map(consumed_input_to_wit).collect(),
        reference_inputs: r
            .reference_inputs
            .into_iter()
            .map(referenced_input_to_wit)
            .collect(),
        outputs: r.outputs.into_iter().map(typed_output_to_wit).collect(),
        mint: r.mint.into_iter().map(mint_entry_to_wit).collect(),
        required_signers: r
            .required_signers
            .into_iter()
            .map(|h| h.as_ref().to_vec())
            .collect(),
        validity_interval: bindings_v2::ValidityInterval {
            valid_from: r.validity_interval.valid_from,
            valid_to: r.validity_interval.valid_to,
        },
        aux_data: r.aux_data,
    }
}

/// Sentinel empty `TypedOutput` returned when the host couldn't
/// resolve a prior output (already-spent input). Modules detect
/// via `prior_output.address.is_empty()`.
fn empty_typed_output() -> bindings_v2::TypedOutput {
    bindings_v2::TypedOutput {
        address: String::new(),
        lovelace: 0,
        assets: Vec::new(),
        // Nothing was resolved, so there is nothing to say about a datum.
        // The empty address is the sentinel a module checks.
        datum: None,
    }
}

fn consumed_input_to_wit(c: mitos_data_plane::ConsumedInput) -> bindings_v2::ConsumedInput {
    bindings_v2::ConsumedInput {
        oref: WitOutputRef {
            tx_hash: c.oref.tx_hash.as_ref().to_vec(),
            index: c.oref.index,
        },
        prior_output: c
            .prior_output
            .map(typed_output_to_wit)
            .unwrap_or_else(empty_typed_output),
        prior_datum: c.prior_datum.map(typed_datum_to_wit),
        redeemer: c.redeemer,
    }
}

fn referenced_input_to_wit(r: mitos_data_plane::ReferencedInput) -> bindings_v2::ReferencedInput {
    bindings_v2::ReferencedInput {
        oref: WitOutputRef {
            tx_hash: r.oref.tx_hash.as_ref().to_vec(),
            index: r.oref.index,
        },
        prior_output: r
            .prior_output
            .map(typed_output_to_wit)
            .unwrap_or_else(empty_typed_output),
        prior_datum: r.prior_datum.map(typed_datum_to_wit),
    }
}

fn mint_entry_to_wit(m: mitos_data_plane::MintEntry) -> bindings_v2::MintEntry {
    bindings_v2::MintEntry {
        policy: m.policy.as_bytes().unwrap_or([0u8; 28]).to_vec(),
        asset_name: m.asset_name,
        quantity_delta: m.quantity_delta,
    }
}

fn typed_output_to_wit(o: mitos_data_plane::TypedOutput) -> bindings_v2::TypedOutput {
    bindings_v2::TypedOutput {
        address: o.address,
        lovelace: o.lovelace,
        assets: o
            .assets
            .into_iter()
            .map(|a| WitAssetEntry {
                asset: WitAssetId {
                    policy: a.policy_id.as_bytes().unwrap_or([0u8; 28]).to_vec(),
                    name: hex::decode(&a.asset_name_hex).unwrap_or_default(),
                },
                quantity: a.quantity,
            })
            .collect(),
        datum: o.datum.map(typed_datum_to_wit),
    }
}

fn typed_datum_to_wit(d: mitos_data_plane::TypedDatum) -> WitTypedDatum {
    WitTypedDatum {
        hash: d.hash.as_ref().to_vec(),
        kind: datum_kind_to_wit(d.kind),
        payload: d.original_cbor.unwrap_or_default(),
    }
}

fn datum_kind_to_wit(kind: mitos_data_plane::DatumKind) -> WitDatumKind {
    match kind {
        mitos_data_plane::DatumKind::Inline => WitDatumKind::Inline,
        mitos_data_plane::DatumKind::Hash => WitDatumKind::Hash,
    }
}

fn chain_point_to_wit(cp: mitos_data_plane::ChainPoint) -> bindings_v2::ChainPoint {
    match cp {
        mitos_data_plane::ChainPoint::Origin => bindings_v2::ChainPoint::Origin,
        mitos_data_plane::ChainPoint::Slot(s) => bindings_v2::ChainPoint::SlotOnly(s),
        mitos_data_plane::ChainPoint::Specific(s, h) => {
            bindings_v2::ChainPoint::Specific(bindings_v2::SpecificPoint {
                slot: s,
                block_hash: h.as_ref().to_vec(),
            })
        }
    }
}

fn from_dp_ref(r: mitos_data_plane::OutputRef) -> WitOutputRef {
    WitOutputRef {
        tx_hash: r.tx_hash.as_ref().to_vec(),
        index: r.index,
    }
}

fn stake_cred_to_wit(c: mitos_data_plane::StakeCred) -> WitStakeCred {
    match c {
        mitos_data_plane::StakeCred::KeyHash(b) => WitStakeCred::KeyHash(b.to_vec()),
        mitos_data_plane::StakeCred::ScriptHash(b) => WitStakeCred::ScriptHash(b.to_vec()),
    }
}

fn into_dp_ref_owned(r: &WitOutputRef) -> wasmtime::Result<mitos_data_plane::OutputRef> {
    let bytes: [u8; 32] = r
        .tx_hash
        .as_slice()
        .try_into()
        .map_err(|_| wasmtime::Error::msg("output-ref tx_hash must be 32 bytes"))?;
    Ok(mitos_data_plane::OutputRef::new(
        pallas_primitives::Hash::new(bytes),
        r.index,
    ))
}

fn from_dp_output(o: mitos_data_plane::TypedOutput) -> WitTypedOutput {
    WitTypedOutput {
        address: o.address,
        lovelace: o.lovelace,
        assets: o
            .assets
            .into_iter()
            .map(|a| WitAssetEntry {
                asset: WitAssetId {
                    policy: a.policy_id.as_bytes().unwrap_or([0u8; 28]).to_vec(),
                    name: hex::decode(&a.asset_name_hex).unwrap_or_default(),
                },
                quantity: a.quantity,
            })
            .collect(),
        // This is the `read-utxos` and `tx-record` route — the two that had
        // no way to reach a datum before, which is the whole reason the
        // field exists.
        datum: o.datum.map(typed_datum_to_wit),
    }
}

// -----------------------------------------------------------------------------
// CIP-68 datum decode
// -----------------------------------------------------------------------------
//
// Moved here from `community-modules/collection-metadata`, which paid
// ~6–12 M wasm fuel per ~14 KB datum (Plutus CBOR → JSON tree →
// string) and could not finish a page of escrow-held reference tokens at
// any `MIN_PAGE`. The JSON conventions are kept byte-identical to the
// module-side decoders (`collection-metadata`, `cip-25-mint`): bytes →
// UTF-8 else `0x…` hex, maps → objects with string-coerced keys,
// constructors → `{__constructor, fields}`, ints → numbers.

/// Which CIP-68 constructor shape a reference-token datum had.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cip68Standard {
    /// `Constructor 0 [metadata, version]`.
    V1,
    /// `Constructor 0 [metadata, version, extra]`.
    V2,
}

/// A decoded CIP-68 reference-token datum.
struct DecodedCip68 {
    /// The datum's first field as JSON, when that field is the asset's
    /// own metadata map.
    metadata_json: Option<String>,
    /// Set instead of `metadata_json` when the first field is a CIP-25
    /// label-721 document — the shape a marketplace escrow writes over
    /// a batch of reference tokens. One entry per named asset, keyed by
    /// the name exactly as the document carries it. See
    /// [`label_721_assets`].
    assets: Vec<(Vec<u8>, String)>,
    version: u64,
    standard: Cip68Standard,
}

/// Decode `Constructor 0 [metadata, version, extra?]`. `None` for
/// anything else — a different constructor, an arity outside 2..=3, or
/// CBOR that does not parse as `PlutusData`.
fn decode_cip68_datum(datum_cbor: &[u8]) -> Option<DecodedCip68> {
    let pd: PlutusData = pallas::codec::minicbor::decode(datum_cbor).ok()?;
    let constr = match pd {
        PlutusData::Constr(c) => c,
        _ => return None,
    };
    // Constructor 0 per spec; tag-121 is alonzo's `Constr 0`
    // encoding, `any_constructor: Some(0)` is the unbounded form.
    if constr.tag != 121 && constr.any_constructor != Some(0) {
        return None;
    }
    let fields: Vec<PlutusData> = constr.fields.into();
    let standard = match fields.len() {
        2 => Cip68Standard::V1,
        3 => Cip68Standard::V2,
        _ => return None,
    };
    // A batch-held output (a marketplace escrow carrying many reference
    // tokens) shares ONE datum across every token in it, and that datum
    // is a label-721 document for the whole batch — not any single
    // token's metadata. Rendering it whole put the same ~10 KB blob on
    // all fifteen tokens, which made one collection's snapshot ~93 MB
    // over the wire. Extract each named asset's own map instead.
    let assets = fields.first().map(label_721_assets).unwrap_or_default();
    let metadata_json = match fields.first() {
        Some(f) if assets.is_empty() => plutus_to_json_string(f).ok(),
        _ => None,
    };
    let version = fields.get(1).and_then(plutus_to_u64).unwrap_or(1);
    Some(DecodedCip68 {
        metadata_json,
        assets,
        version,
        standard,
    })
}

/// Read `{ "721": { <policy>: { <asset name>: <metadata> } } }` into one
/// `(asset name, metadata JSON)` per named asset. Empty for any other
/// shape, which is the ordinary case: a reference token's own datum is
/// the metadata map itself, not a wrapper around it.
///
/// Deliberately strict about the wrapper (a bytes key that IS `721`, a
/// map of maps under it) so a genuine metadata map that happens to
/// carry a `721` attribute is not mistaken for a batch document.
fn label_721_assets(field: &PlutusData) -> Vec<(Vec<u8>, String)> {
    let PlutusData::Map(top) = field else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (key, by_policy) in top.iter() {
        if !is_721_key(key) {
            continue;
        }
        let PlutusData::Map(by_policy) = by_policy else {
            continue;
        };
        for (_, by_name) in by_policy.iter() {
            let PlutusData::Map(by_name) = by_name else {
                continue;
            };
            for (name, metadata) in by_name.iter() {
                let PlutusData::BoundedBytes(name) = name else {
                    continue;
                };
                if let Ok(json) = plutus_to_json_string(metadata) {
                    out.push((name.to_vec(), json));
                }
            }
        }
    }
    out
}

fn is_721_key(pd: &PlutusData) -> bool {
    match pd {
        PlutusData::BoundedBytes(b) => {
            let bytes: &[u8] = b;
            bytes == &b"721"[..]
        }
        _ => false,
    }
}

fn plutus_to_u64(pd: &PlutusData) -> Option<u64> {
    match pd {
        PlutusData::BigInt(pallas_primitives::BigInt::Int(n)) => u64::try_from(i128::from(*n)).ok(),
        _ => None,
    }
}

fn plutus_to_json_string(pd: &PlutusData) -> Result<String, String> {
    let value = plutus_to_json_value(pd)?;
    serde_json::to_string(&value).map_err(|e| format!("json: {e}"))
}

fn plutus_to_json_value(pd: &PlutusData) -> Result<serde_json::Value, String> {
    use serde_json::Value;
    Ok(match pd {
        PlutusData::Constr(c) => {
            let mut obj = serde_json::Map::new();
            let ctor = c.any_constructor.unwrap_or(0);
            obj.insert(
                "__constructor".to_owned(),
                Value::Number(serde_json::Number::from(ctor)),
            );
            let mut fields_arr = Vec::new();
            for f in c.fields.iter() {
                fields_arr.push(plutus_to_json_value(f)?);
            }
            obj.insert("fields".to_owned(), Value::Array(fields_arr));
            Value::Object(obj)
        }
        PlutusData::Map(entries) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in entries.iter() {
                let key = plutus_key_to_string(k);
                obj.insert(key, plutus_to_json_value(v)?);
            }
            Value::Object(obj)
        }
        PlutusData::BigInt(i) => match i {
            pallas_primitives::BigInt::Int(n) => {
                let raw = i128::from(*n);
                if let Ok(v) = i64::try_from(raw) {
                    Value::Number(v.into())
                } else {
                    Value::String(raw.to_string())
                }
            }
            pallas_primitives::BigInt::BigUInt(b) | pallas_primitives::BigInt::BigNInt(b) => {
                Value::String(format!("0x{}", hex::encode(&**b)))
            }
        },
        PlutusData::BoundedBytes(b) => {
            let bytes: &[u8] = b;
            match std::str::from_utf8(bytes) {
                Ok(s) => Value::String(s.to_owned()),
                Err(_) => Value::String(format!("0x{}", hex::encode(bytes))),
            }
        }
        PlutusData::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr.iter() {
                out.push(plutus_to_json_value(item)?);
            }
            Value::Array(out)
        }
    })
}

fn plutus_key_to_string(pd: &PlutusData) -> String {
    match pd {
        PlutusData::BoundedBytes(b) => match std::str::from_utf8(b) {
            Ok(s) => s.to_owned(),
            Err(_) => format!("0x{}", hex::encode(&**b)),
        },
        PlutusData::BigInt(pallas_primitives::BigInt::Int(n)) => i128::from(*n).to_string(),
        _ => {
            // Non-string keys aren't spec-compliant for CIP-68
            // metadata but shouldn't crash us. Encode whatever
            // we got as hex so consumers can recover it.
            let mut buf = Vec::new();
            if pallas::codec::minicbor::encode(pd, &mut buf).is_ok() {
                format!("0x{}", hex::encode(&buf))
            } else {
                "<unencodable>".to_owned()
            }
        }
    }
}

#[cfg(test)]
mod cip68_tests {
    use super::*;

    /// `Constr 0 [{"name": "MyPart"}, 1]` — the CIP-68 v1 shape.
    const V1: &str = "d87982a1446e616d65464d795061727401";

    /// `Constr 0 [{"name": "MyPart"}, 1, 0]` — v2 adds the third field.
    const V2: &str = "d87983a1446e616d65464d79506172740100";

    /// `Constr 0 [1]` — a constructor, but not the CIP-68 arity.
    const WRONG_ARITY: &str = "d8798101";

    /// A bare map, not a constructor at all.
    const NOT_A_CONSTRUCTION: &str = "a10102";

    /// `Constr 0 [{"721": {<28-byte policy>: {"Name01": {"name": "MyPart"},
    /// "Name02": {"name": "Other"}}}}, 1]` — a marketplace escrow batch,
    /// which is what 201 of OTK Pirates' 203 live outputs carry.
    const BATCH_721: &str = concat!(
        "d87982a143373231a1581c",
        "43434343434343434343434343434343434343434343434343434343",
        "a2",
        "464e616d653031a1446e616d65464d7950617274",
        "464e616d653032a1446e616d65454f74686572",
        "01",
    );

    /// `Constr 0 [{"721": 1}, 1]` — the key, but not the document shape.
    const SEVEN_TWENTY_ONE_NOT_A_DOCUMENT: &str = "d87982a1433732310101";

    /// `Constr 0 [{"722": {<policy>: {"Name01": …}}}, 1]` — a different label.
    const OTHER_LABEL: &str = concat!(
        "d87982a143373232a1581c",
        "43434343434343434343434343434343434343434343434343434343",
        "a1464e616d653031a1446e616d65464d7950617274",
        "01",
    );

    fn decode(hex_cbor: &str) -> Option<DecodedCip68> {
        decode_cip68_datum(&hex::decode(hex_cbor).expect("test vector is hex"))
    }

    fn json_of(s: &str) -> serde_json::Value {
        serde_json::from_str(s).expect("valid json")
    }

    #[test]
    fn decodes_cip68_v1_metadata_and_version() {
        let d = decode(V1).expect("v1 shape decodes");
        assert_eq!(d.standard, Cip68Standard::V1);
        assert_eq!(d.version, 1);
        assert!(d.assets.is_empty(), "a single-token datum is not a batch");
        assert_eq!(
            json_of(d.metadata_json.as_deref().expect("metadata map renders")),
            serde_json::json!({ "name": "MyPart" }),
        );
    }

    #[test]
    fn decodes_cip68_v2_as_its_own_standard() {
        let d = decode(V2).expect("v2 shape decodes");
        assert_eq!(d.standard, Cip68Standard::V2);
        assert_eq!(d.version, 1);
    }

    #[test]
    fn a_batch_label_721_document_is_split_per_asset() {
        let d = decode(BATCH_721).expect("batch shape decodes");
        assert_eq!(
            d.metadata_json, None,
            "the whole batch document is never one token's metadata",
        );
        assert_eq!(d.assets.len(), 2);
        assert_eq!(d.assets[0].0, b"Name01");
        assert_eq!(
            json_of(&d.assets[0].1),
            serde_json::json!({ "name": "MyPart" })
        );
        assert_eq!(d.assets[1].0, b"Name02");
        assert_eq!(
            json_of(&d.assets[1].1),
            serde_json::json!({ "name": "Other" })
        );
        // The shape is still the datum's, not the document's: consumers key
        // CIP-68 entries by `000de140` + suffix, so this must not change.
        assert_eq!(d.standard, Cip68Standard::V1);
        assert_eq!(d.version, 1);
    }

    #[test]
    fn a_721_attribute_that_is_not_a_document_is_left_whole() {
        let d = decode(SEVEN_TWENTY_ONE_NOT_A_DOCUMENT).expect("shape decodes");
        assert!(d.assets.is_empty());
        assert_eq!(
            json_of(d.metadata_json.as_deref().expect("metadata map renders")),
            serde_json::json!({ "721": 1 }),
        );
    }

    #[test]
    fn a_different_label_is_not_a_721_document() {
        let d = decode(OTHER_LABEL).expect("shape decodes");
        assert!(d.assets.is_empty());
        assert!(d.metadata_json.is_some());
    }

    #[test]
    fn a_constructor_of_the_wrong_arity_is_not_cip68_metadata() {
        assert!(decode(WRONG_ARITY).is_none());
        assert!(decode(NOT_A_CONSTRUCTION).is_none());
    }

    #[test]
    fn malformed_cbor_is_not_a_trap() {
        assert!(decode_cip68_datum(&[0xff, 0x00]).is_none());
    }
}
