//! Script hashes vendored from the address registry, beyond what
//! `mitos-dex-decode`'s venue table already names.
//!
//! SOURCE: `theyexist/address-registry/resolved/registry.json`, generated
//! 2026-11-19 (strica `32e48876`, eternl `af081fbf`, plus the registry's own
//! authored entries), read 2026-11-29. Taken: the `DEX` / `MARKETPLACE` /
//! `exchange` / `marketplace` entries that are SPENDING validators a trade
//! passes through — orders, requests, pools, books, sale and offer contracts.
//! Left out: minting policies, staking/harvest/vesting/lock contracts,
//! factories, settings, batch witnesses and swap modules (stake or mint
//! scripts, never a payment credential), and Iagon and NEWM's staking side
//! (a storage marketplace and governance, not trading).
//!
//! Overlap with the venue table is harmless — `allow_list` dedupes, and
//! `no_contract_is_both_dex_and_marketplace` guards the one conflict that
//! would matter. One row per contract, so the module is `rustfmt::skip`.

use super::ScriptRole;

pub(super) const VENDORED: &[(&str, ScriptRole, &str)] = &[
    // ── DEX (strica / eternl) ───────────────────────────────────────────
    ("00fb107bfbd51b3a5638867d3688e986ba38ff34fb738f5bd42b20d5", ScriptRole::Dex, "MuesliSwap orderbook"),
    ("15b95fdaceeb507073a1bd198803373beeafbd82560fbf8abe9073ff", ScriptRole::Dex, "MuesliSwap orderbook"),
    ("ea184d0a7e640c4b5daa3f2cef851e75477729c2fd89f6ffbed7874c", ScriptRole::Dex, "MuesliSwap orderbook"),
    ("f1ec90d33208778214cdc7fa90858ac5620253d99f84c10335928cab", ScriptRole::Dex, "MuesliSwap orderbook"),
    ("fea3f75281aa7f3f9f1a488030006cecd96290e9d3e7921a6b10c903", ScriptRole::Dex, "MuesliSwap orderbook"),
    ("7045237d1eb0199c84dffe58fe6df7dc5d255eb4d418e4146d5721f8", ScriptRole::Dex, "MuesliSwap AMM pool"),
    ("e8baad9288dc9abdc099b46f2ac006b1a82c7df4996e067f00c04e8d", ScriptRole::Dex, "MuesliSwap AMM pool"),
    ("1b3c5a646a018e0cfbd40fba97518c8e955e5869f0afd4f8c568493e", ScriptRole::Dex, "MuesliSwap deposit"),
    ("73ede893f547edbd25da6953fda33caacd01f44047922bf7c5ceb951", ScriptRole::Dex, "MuesliSwap deposit"),
    ("4136eeede1a49030451ee3a09d900959bafeafd9b536e59345ac780f", ScriptRole::Dex, "MuesliSwap CL pool"),
    ("fc8fbdf64f25e04ec78052aa1a997b93867608951608fd74ca2fa83b", ScriptRole::Dex, "MuesliSwap CL deposit"),
    ("edfff663d37fc5f9753bc4222e0da2bfe08aa48db0837d2c329adeb3", ScriptRole::Dex, "Genius Yield order"),
    ("a8d7ff5cf4c117270288372f9ac8e1ce5b758ae15a7851c41661a48c", ScriptRole::Dex, "Genius Yield order v1.1"),
    ("075e09eb0fa89e1dc34691b3c56a7f437e60ac5ea67b338f2e176e20", ScriptRole::Dex, "Spectrum deposit order"),
    ("2618e94cdb06792f05ae9b1ec78b0231f4b7f4215b1b4cf52e6342de", ScriptRole::Dex, "Spectrum swap order"),
    ("83da79f531c19f9ce4d85359f56968a742cf05cc25ed3ca48c302dee", ScriptRole::Dex, "Spectrum redeem order"),
    ("6b9c456aa650cb808a9ab54326e039d5235ed69f069c9664a8fe5b69", ScriptRole::Dex, "Spectrum AMM pool"),
    ("e628bfd68c07a7a38fcd7d8df650812a9dfdbee54b1ed4c25c87ffbf", ScriptRole::Dex, "Spectrum AMM pool"),
    ("464eeee89f05aff787d40045af2a40a83fd96c513197d32fbc54ff02", ScriptRole::Dex, "Splash order"),
    ("dbe7a3d8a1d82990992a38eea1a2efaa68e931e252fc92ca1383809b", ScriptRole::Dex, "Splash older spot order / DexHunter"),
    ("9dee0659686c3ab807895c929e3284c11222affd710b09be690f924d", ScriptRole::Dex, "Splash fee-switch pool"),
    ("f002facfd69d51b63e7046c6d40349b0b17c8dd775ee415c66af3ccc", ScriptRole::Dex, "Splash fee-switch pool"),
    ("cb684a69e78907a9796b21fc150a758af5f2805e5ed5d5a8ce9f76f1", ScriptRole::Dex, "Splash royalty pool"),
    ("c5283689ea30e0920c50adf77345b5809c05c962cc111e0f1d2dbedb", ScriptRole::Dex, "Splash balance pool"),
    ("f60fd1e70f4b9dfc09cdde8d7f7f1277de2694c82a516d7d3cc9e03e", ScriptRole::Dex, "Splash balance pool"),
    ("5d3df99fcfbbf282bd76a3d76a2e30bdd22e61c56f1462447938933b", ScriptRole::Dex, "Splash stableswap pool"),
    ("3771abe5d236a51ace13c738885e29845fd5ef9ee90ed0efb420d275", ScriptRole::Dex, "Splash stableswap deposit"),
    ("4e7acc95834f1b86c54e9b9e38f3c1f72f848a52eb994da50d5f825f", ScriptRole::Dex, "Splash stableswap redeem"),
    ("680f52841c06f32cecdcdeff2c20ce6b70c2a5249b94d1a2b4eff294", ScriptRole::Dex, "Splash CFP deposit"),
    ("87f504b07add9e1d74ae102f53ab7f9ff2456dee897a43d8e27b348b", ScriptRole::Dex, "Splash CFP redeem"),
    ("99b82cb994dc2af44c12cb5daf5ad274211622800467af5bd8c32352", ScriptRole::Dex, "Splash weighted deposit"),
    ("b8a2bba77a5b50ac297032a7b0261f375a269ee3623d65172b384ba7", ScriptRole::Dex, "Splash weighted redeem"),
    ("fa6a58bbe2d0ff05534431c8e2f0ef2cbdc1602a8456e4b13c8f3077", ScriptRole::Dex, "SundaeSwap V3 order"),
    ("e0302560ced2fdcbfcb2602697df970cd0d6a38f94b32703f51c312b", ScriptRole::Dex, "SundaeSwap V3 pool"),
    ("07eb2fb09d9dd6603870ce6f84c8f8506249152173ddf0c77f1f07ec", ScriptRole::Dex, "SundaeSwap V4 order"),
    ("21c9b7b965646069f9becebf8b4c3cedaf84c19b109eaa5980a14a26", ScriptRole::Dex, "SundaeSwap V4 pool"),
    ("4020e7fc2de75a0729c3cc3af715b34d98381e0cdbcfa99c950bc3ac", ScriptRole::Dex, "SundaeSwap"),
    ("a65ca58a4e9c755fa830173d2a5caed458ac0c73f97db7faae2e7e3b", ScriptRole::Dex, "Minswap V1 order"),
    ("e1317b152faac13426e6a83e06ff88a4d62cce3c1634ab0a5ec13309", ScriptRole::Dex, "Minswap V1 pool"),
    ("c3e28c36c3447315ba5a56f33da6a6ddc1770a876a8d9f0cb3a97c4c", ScriptRole::Dex, "Minswap V2 order"),
    ("ea07b733d932129c378af627436e7cbc2ef0bf96e0036bb51b3bde6b", ScriptRole::Dex, "Minswap V2 pool"),
    ("86ae9eebd8b97944a45201e4aec1330a72291af2d071644bba015959", ScriptRole::Dex, "WingRiders V1 CP request"),
    ("e6c90a5923713af5786963dee0fdffd830ca7e0c86a041d9e5833e91", ScriptRole::Dex, "WingRiders V1 CP pool"),
    ("c5e0385012d5f010b1dc7ab42ba632944052de232051ec6ce3bfd72e", ScriptRole::Dex, "WingRiders V1 stableswap request"),
    ("9868d58fbfcc2b14cfc7d9eec0b765e7e6fc4e950c9c2748ace9ce61", ScriptRole::Dex, "WingRiders V1 stableswap pool"),
    ("c134d839a64a5dfb9b155869ef3f34280751a622f69958baa8ffd29c", ScriptRole::Dex, "WingRiders V2 CP request"),
    ("af97793b8702f381976cec83e303e9ce17781458c73c4bb16fe02b83", ScriptRole::Dex, "WingRiders V2 CP pool"),
    ("23680ea6701b56f2c12ae79d8af94fd36f509b7b007029c7ce114840", ScriptRole::Dex, "WingRiders V2 stableswap request"),
    ("946ae228430f2fc64aa8b3acb910ee27e9b3e47aa8f925fac27834a1", ScriptRole::Dex, "WingRiders V2 stableswap pool"),
    ("1af84a9e697e1e7b042a0a06f061e88182feb9e9ada950b36a916bd5", ScriptRole::Dex, "SaturnSwap swap"),
    ("d8dca28a22475d2bf4614e3ca59735a7bac3ad1e8310d3ca96c1f59d", ScriptRole::Dex, "OrbitWan xOTC offer"),
    // ── DEX (registry-authored `exchange`) ──────────────────────────────
    ("158074bbfde02f3905afb423e10474944f01c006213469dbd756a278", ScriptRole::Dex, "VyFi"),
    ("cd2d50a2f836ab27a75f13d6b98a54c008848f91ea3bc025c27e76da", ScriptRole::Dex, "VyFi"),
    ("2025463437ee5d64e89814a66ce7f98cb184a66ae85a2fbbfd750106", ScriptRole::Dex, "DexHunter"),
    ("6ec4acc3fbbd570ada625f24902777cec5d7a349fa0f3c7ba87b0cff", ScriptRole::Dex, "DexHunter"),
    ("97f1732964905b3c71d12163968814ac5f3be77abc94830a84d32cf9", ScriptRole::Dex, "DexHunter"),
    ("da5b47aed3955c9132ee087796fa3b58a1ba6173fa31a7bc29e56d4e", ScriptRole::Dex, "CSWAP"),
    ("ed97e0a1394724bb7cb94f20acf627abc253694c92b88bf8fb4b7f6f", ScriptRole::Dex, "CSWAP"),
    ("d9143ac63473b17a215d1b7484dfb6ac6b4a0005beb0e26a6ca02c96", ScriptRole::Dex, "snek.fun bonding curve"),
    ("0116b17c1f359bf0190cff4abf0ffc1adac8cc05288e0691f206a448", ScriptRole::Dex, "Axo"),
    ("0c98fd7b3590ad664e4589ee484c6ec14eada08ee3f557706a62eab1", ScriptRole::Dex, "Axo"),
    ("2e36ac845a6f847d76acf553ed52c28b1fd1e8cee39ca5ba8c2e91d9", ScriptRole::Dex, "Axo"),
    ("2fbcfa4fa5a53553c644fb2fc4162206b526be60b86b881ffe57241f", ScriptRole::Dex, "Axo"),
    ("394ff8e31ad31a21876a22b68b99d187178b6341a0f70686b3fa0649", ScriptRole::Dex, "Axo"),
    ("486fd50580610334b3f59a851aead250627b8c72b2018a24e35918d2", ScriptRole::Dex, "Axo"),
    ("55ff0e63efa0694e8065122c552e80c7b51768b7f20917af25752a7c", ScriptRole::Dex, "Axo"),
    ("66a6bfe25e7e73c6c27ebbc1d13dd18b74da6eab003762e809a65c8f", ScriptRole::Dex, "Axo"),
    ("6b35255f5a768be1dd664d85529743e8632153b1a24621a7c20c9bea", ScriptRole::Dex, "Axo"),
    ("6de585ce16c7a4a101f55c06327d1501d65d54cba96afb4be66573bd", ScriptRole::Dex, "Axo"),
    ("765fb5aeefdcd6a598ee998091c05d37241d4e6b761bd2a5032c2934", ScriptRole::Dex, "Axo"),
    ("8f2fee1e5be61e3d58368a7d10db6eba60543bbe63885d7754a47155", ScriptRole::Dex, "Axo"),
    ("9fd41da27127452544bb441905af003d6bc1ea1220eaa336d622121c", ScriptRole::Dex, "Axo"),
    ("c2c756eb9b1c8ac5d376b6ae7f474931bdecf40279b73ad4de57d0e7", ScriptRole::Dex, "Axo"),
    ("c8b1252870525ab48a7d90ef29132f252b8391db63565d08cceddb66", ScriptRole::Dex, "Axo"),
    ("d31d1f8e727ce3d94d791ea6fb1502ec9283f5d86e54a4da4fde8b25", ScriptRole::Dex, "Axo"),
    ("db39df384ce0bb895d1601b1fbb876afbc3ead6bf60a1e94ded9a069", ScriptRole::Dex, "Axo"),
    ("dfbb7ee1edcea9d3cf87e2e42ed2ea1071eb8a670ce654f229c8d96c", ScriptRole::Dex, "Axo"),
    ("f731111234a2508a3fa55c1897b3e07e5e5892d4115c2336ad277aef", ScriptRole::Dex, "Axo"),
    ("fcc896deb55dd1befccc6246e886c1f08def3fe673d0009008222684", ScriptRole::Dex, "Axo"),
    // ── NFT marketplaces ────────────────────────────────────────────────
    // jpg.store V1 sale + V2 offer — the payment credential of
    // `mitos-marketplace-decode`'s JPG_V1_ADDR and JPG_OFFER_V2_ADDR.
    ("9068a7a3f008803edac87af1619860f2cdcde40c26987325ace138ad", ScriptRole::Marketplace, "jpg.store V1 sale / V2 offer"),
    // jpg.store V2/V3 sale — one validator, two bech32 forms (JPG_V2/V3_ADDR).
    ("c727443d77df6cff95dca383994f4c3024d03ff56b02ecc22b0f3f65", ScriptRole::Marketplace, "jpg.store V2/V3 sale"),
    // `mitos-marketplace-decode::sales::WAYUP_SALE_CRED`.
    ("a76f0fb801a29f591e9871576508d85b0b5f3c38774f65032f58fdad", ScriptRole::Marketplace, "Wayup sale"),
    ("27d46ecbec94b052d8f875cf3beafd0e8ca40e8ad069f677e0a128ea", ScriptRole::Marketplace, "Wayup offer"),
    ("387756888f0016dbcdf5a1d77816aca87e666002075cf2221a612cbf", ScriptRole::Marketplace, "Token Riot marketplace"),
    ("bf5ba087d428e870a809c3e88fa8de019e01f5f31582c0e4abcb42bd", ScriptRole::Marketplace, "NEWM marketplace sale"),
    ("fd4572b20a1d76e7dc0aaa548579bacc2b318a4862a7e12f94b7e76d", ScriptRole::Marketplace, "NEWM marketplace queue"),
];
