// This file is Copyright its original authors, visible in version control history.
//
// This file is licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license <LICENSE-MIT or
// http://opensource.org/licenses/MIT>, at your option. You may not use this file except in
// accordance with one or both of these licenses.

//! Objects related to liquidity management.

use std::collections::HashMap;
use std::ops::Deref;
use std::str::FromStr;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use bitcoin::hashes::{sha256, Hash};
use bitcoin::secp256k1::{PublicKey, Secp256k1};
use bitcoin::Transaction;
use chrono::Utc;
use lightning::events::HTLCHandlingFailureType;
use lightning::ln::channelmanager::{
	InterceptId, MIN_CLTV_EXPIRY_DELTA, MIN_FINAL_CLTV_EXPIRY_DELTA,
};
use lightning::ln::msgs::SocketAddress;
use lightning::ln::types::ChannelId;
use lightning::util::errors::APIError;
use lightning::util::persist::KVStoreSync;
use lightning::routing::router::{RouteHint, RouteHintHop};
use lightning_invoice::{Bolt11Invoice, Bolt11InvoiceDescription, InvoiceBuilder, RoutingFees};
use lightning_liquidity::events::LiquidityEvent;
use lightning_liquidity::lsps0::ser::{LSPSDateTime, LSPSRequestId};
use lightning_liquidity::lsps1::client::LSPS1ClientConfig as LdkLSPS1ClientConfig;
use lightning_liquidity::lsps1::event::LSPS1ClientEvent;
use lightning_liquidity::lsps1::msgs::{
	LSPS1ChannelInfo, LSPS1Options, LSPS1OrderId, LSPS1OrderParams,
};
use lightning_liquidity::lsps2::client::LSPS2ClientConfig as LdkLSPS2ClientConfig;
use lightning_liquidity::lsps2::event::{LSPS2ClientEvent, LSPS2ServiceEvent};
use lightning_liquidity::lsps2::msgs::{LSPS2OpeningFeeParams, LSPS2RawOpeningFeeParams};
use lightning_liquidity::lsps2::service::LSPS2ServiceConfig as LdkLSPS2ServiceConfig;
use lightning_liquidity::lsps2::utils::compute_opening_fee;
use lightning_liquidity::{LiquidityClientConfig, LiquidityServiceConfig};
use lightning_types::payment::PaymentHash;
use rand::Rng;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::builder::BuildError;
use crate::chain::ChainSource;
use crate::connection::ConnectionManager;
use crate::logger::{log_debug, log_error, log_info, LdkLogger, Logger};
use crate::runtime::Runtime;
use crate::types::{
	Broadcaster, ChannelManager, DynStore, KeysManager, LiquidityManager, PeerManager, Wallet,
};
use crate::{total_anchor_channels_reserve_sats, Config, Error};

const LIQUIDITY_REQUEST_TIMEOUT_SECS: u64 = 5;

const LSPS2_GETINFO_REQUEST_EXPIRY: Duration = Duration::from_secs(60 * 60 * 24);
const LSPS2_CHANNEL_CLTV_EXPIRY_DELTA: u32 = 72;

/// Penahan HTLC (Fase 1): HTLC ke peer yang sudah punya channel tapi sedang
/// offline ditahan di `ChannelManager::pending_intercepted_htlcs` sampai peer
/// kembali online (diteruskan) atau anggaran CLTV-nya habis (digagalkan
/// eksplisit oleh sweeper — uji regtest 10 Des 2026 membuktikan TIDAK ada
/// fail-back otomatis untuk HTLC intercept di rust-lightning 0.2.0).
///
/// Hold-SCID diterbitkan per peer via `register_hold_scid` / `ensure_hold_scid`;
/// invoice hold WAJIB membawa SCID itu di route hint-nya (lihat
/// `Bolt11Payment::receive_via_hold_scid`).

/// Delta CLTV minimum invoice hold: rust-lightning menolak HTLC bila
/// `incoming − outgoing < MIN_CLTV_EXPIRY_DELTA` (48). Diambil dari konstanta
/// `lightning` itu sendiri, bukan angka karangan — JANGAN samakan dengan
/// `MIN_FINAL_CLTV_EXPIRY_DELTA` (42, bawaan invoice) atau delta JIT
/// produksi (44, jangan diubah sebelum verifikasi versi binary).
pub(crate) const HOLD_MIN_CLTV_DELTA: u16 = MIN_CLTV_EXPIRY_DELTA;

/// Delta CLTV target invoice hold (keputusan NUX 10 Des 2026): ~14 jam pada
/// blok ~6 menit. Dipakai sebagai bawaan saat mendaftarkan hold-SCID dan
/// sebagai anggaran penahan sweeper.
pub(crate) const HOLD_CLTV_DELTA_TARGET: u16 = 144;

/// Margin fail sweeper (blok): HTLC tertahan digagalkan saat
/// `tinggi_saat_ini >= tinggi_kedaluwarsa_perkiraan - margin`, supaya fail
/// off-chain sempat sampai ke pengirim sebelum CLTV benar-benar habis.
pub(crate) const HOLD_FAIL_MARGIN_BLOCKS: u32 = 12;

/// Namespace KV store untuk state penahan (registry hold-SCID + tabel HTLC
/// tertahan). Dipersistensi sebagai satu dokumen JSON agar snapshot-nya
/// atomik; dibaca ulang saat `build()`.
const HOLD_PERSIST_PRIMARY_NAMESPACE: &str = "hold";
const HOLD_PERSIST_SECONDARY_NAMESPACE: &str = "";
const HOLD_PERSIST_KEY: &str = "state";

struct LSPS1Client {
	lsp_node_id: PublicKey,
	lsp_address: SocketAddress,
	token: Option<String>,
	ldk_client_config: LdkLSPS1ClientConfig,
	pending_opening_params_requests:
		Mutex<HashMap<LSPSRequestId, oneshot::Sender<LSPS1OpeningParamsResponse>>>,
	pending_create_order_requests: Mutex<HashMap<LSPSRequestId, oneshot::Sender<LSPS1OrderStatus>>>,
	pending_check_order_status_requests:
		Mutex<HashMap<LSPSRequestId, oneshot::Sender<LSPS1OrderStatus>>>,
}

#[derive(Debug, Clone)]
pub(crate) struct LSPS1ClientConfig {
	pub node_id: PublicKey,
	pub address: SocketAddress,
	pub token: Option<String>,
}

struct LSPS2Client {
	lsp_node_id: PublicKey,
	lsp_address: SocketAddress,
	token: Option<String>,
	ldk_client_config: LdkLSPS2ClientConfig,
	pending_fee_requests: Mutex<HashMap<LSPSRequestId, oneshot::Sender<LSPS2FeeResponse>>>,
	pending_buy_requests: Mutex<HashMap<LSPSRequestId, oneshot::Sender<LSPS2BuyResponse>>>,
}

#[derive(Debug, Clone)]
pub(crate) struct LSPS2ClientConfig {
	pub node_id: PublicKey,
	pub address: SocketAddress,
	pub token: Option<String>,
}

struct LSPS2Service {
	service_config: LSPS2ServiceConfig,
	ldk_service_config: LdkLSPS2ServiceConfig,
}

/// Represents the configuration of the LSPS2 service.
///
/// See [bLIP-52 / LSPS2] for more information.
///
/// [bLIP-52 / LSPS2]: https://github.com/lightning/blips/blob/master/blip-0052.md
#[derive(Debug, Clone)]
pub struct LSPS2ServiceConfig {
	/// A token we may require to be sent by the clients.
	///
	/// If set, only requests matching this token will be accepted.
	pub require_token: Option<String>,
	/// Indicates whether the LSPS service will be announced via the gossip network.
	pub advertise_service: bool,
	/// The fee we withhold for the channel open from the initial payment.
	///
	/// This fee is proportional to the client-requested amount, in parts-per-million.
	pub channel_opening_fee_ppm: u32,
	/// The proportional overprovisioning for the channel.
	///
	/// This determines, in parts-per-million, how much value we'll provision on top of the amount
	/// we need to forward the payment to the client.
	///
	/// For example, setting this to `100_000` will result in a channel being opened that is 10%
	/// larger than then the to-be-forwarded amount (i.e., client-requested amount minus the
	/// channel opening fee fee).
	pub channel_over_provisioning_ppm: u32,
	/// The minimum fee required for opening a channel.
	pub min_channel_opening_fee_msat: u64,
	/// The minimum number of blocks after confirmation we promise to keep the channel open.
	pub min_channel_lifetime: u32,
	/// The maximum number of blocks that the client is allowed to set its `to_self_delay` parameter.
	pub max_client_to_self_delay: u32,
	/// The minimum payment size that we will accept when opening a channel.
	pub min_payment_size_msat: u64,
	/// The maximum payment size that we will accept when opening a channel.
	pub max_payment_size_msat: u64,
	/// The minimum size of a JIT channel opened by the service.
	///
	/// The channel size computed from the to-be-forwarded amount (including
	/// over-provisioning) is raised to at least this value. Small channels can
	/// otherwise leave too little forward headroom once the commitment-fee
	/// reservation (which scales with the feerate estimator) is accounted for,
	/// making the initial payment unforwardable.
	///
	/// Set to `0` to disable the floor.
	pub min_jit_channel_size_msat: u64,
	/// Use the 'client-trusts-LSP' trust model.
	///
	/// When set, the service will delay *broadcasting* the JIT channel's funding transaction until
	/// the client claimed sufficient HTLC parts to pay for the channel open.
	///
	/// Note this will render the flow incompatible with clients utilizing the 'LSP-trust-client'
	/// trust model, i.e., in turn delay *claiming* any HTLCs until they see the funding
	/// transaction in the mempool.
	///
	/// Please refer to [`bLIP-52`] for more information.
	///
	/// [`bLIP-52`]: https://github.com/lightning/blips/blob/master/blip-0052.md#trust-models
	pub client_trusts_lsp: bool,
}

pub(crate) struct LiquiditySourceBuilder<L: Deref>
where
	L::Target: LdkLogger,
{
	lsps1_client: Option<LSPS1Client>,
	lsps2_client: Option<LSPS2Client>,
	lsps2_service: Option<LSPS2Service>,
	wallet: Arc<Wallet>,
	channel_manager: Arc<ChannelManager>,
	keys_manager: Arc<KeysManager>,
	chain_source: Arc<ChainSource>,
	tx_broadcaster: Arc<Broadcaster>,
	kv_store: Arc<DynStore>,
	config: Arc<Config>,
	logger: L,
}

impl<L: Deref> LiquiditySourceBuilder<L>
where
	L::Target: LdkLogger,
{
	pub(crate) fn new(
		wallet: Arc<Wallet>, channel_manager: Arc<ChannelManager>, keys_manager: Arc<KeysManager>,
		chain_source: Arc<ChainSource>, tx_broadcaster: Arc<Broadcaster>, kv_store: Arc<DynStore>,
		config: Arc<Config>, logger: L,
	) -> Self {
		let lsps1_client = None;
		let lsps2_client = None;
		let lsps2_service = None;
		Self {
			lsps1_client,
			lsps2_client,
			lsps2_service,
			wallet,
			channel_manager,
			keys_manager,
			chain_source,
			tx_broadcaster,
			kv_store,
			config,
			logger,
		}
	}

	pub(crate) fn lsps1_client(
		&mut self, lsp_node_id: PublicKey, lsp_address: SocketAddress, token: Option<String>,
	) -> &mut Self {
		// TODO: allow to set max_channel_fees_msat
		let ldk_client_config = LdkLSPS1ClientConfig { max_channel_fees_msat: None };
		let pending_opening_params_requests = Mutex::new(HashMap::new());
		let pending_create_order_requests = Mutex::new(HashMap::new());
		let pending_check_order_status_requests = Mutex::new(HashMap::new());
		self.lsps1_client = Some(LSPS1Client {
			lsp_node_id,
			lsp_address,
			token,
			ldk_client_config,
			pending_opening_params_requests,
			pending_create_order_requests,
			pending_check_order_status_requests,
		});
		self
	}

	pub(crate) fn lsps2_client(
		&mut self, lsp_node_id: PublicKey, lsp_address: SocketAddress, token: Option<String>,
	) -> &mut Self {
		let ldk_client_config = LdkLSPS2ClientConfig {};
		let pending_fee_requests = Mutex::new(HashMap::new());
		let pending_buy_requests = Mutex::new(HashMap::new());
		self.lsps2_client = Some(LSPS2Client {
			lsp_node_id,
			lsp_address,
			token,
			ldk_client_config,
			pending_fee_requests,
			pending_buy_requests,
		});
		self
	}

	pub(crate) fn lsps2_service(
		&mut self, promise_secret: [u8; 32], service_config: LSPS2ServiceConfig,
	) -> &mut Self {
		let ldk_service_config = LdkLSPS2ServiceConfig { promise_secret };
		self.lsps2_service = Some(LSPS2Service { service_config, ldk_service_config });
		self
	}

	pub(crate) async fn build(self) -> Result<LiquiditySource<L>, BuildError> {
		let liquidity_service_config = self.lsps2_service.as_ref().map(|s| {
			let lsps2_service_config = Some(s.ldk_service_config.clone());
			let lsps5_service_config = None;
			let advertise_service = s.service_config.advertise_service;
			LiquidityServiceConfig { lsps2_service_config, lsps5_service_config, advertise_service }
		});

		let lsps1_client_config = self.lsps1_client.as_ref().map(|s| s.ldk_client_config.clone());
		let lsps2_client_config = self.lsps2_client.as_ref().map(|s| s.ldk_client_config.clone());
		let lsps5_client_config = None;
		let liquidity_client_config = Some(LiquidityClientConfig {
			lsps1_client_config,
			lsps2_client_config,
			lsps5_client_config,
		});

		let liquidity_manager = Arc::new(
			LiquidityManager::new(
				Arc::clone(&self.keys_manager),
				Arc::clone(&self.keys_manager),
				Arc::clone(&self.channel_manager),
				Some(Arc::clone(&self.chain_source)),
				None,
				Arc::clone(&self.kv_store),
				Arc::clone(&self.tx_broadcaster),
				liquidity_service_config,
				liquidity_client_config,
			)
			.await
			.map_err(|_| BuildError::ReadFailed)?,
		);

		let liquidity_source = LiquiditySource {
			lsps1_client: self.lsps1_client,
			lsps2_client: self.lsps2_client,
			lsps2_service: self.lsps2_service,
			wallet: self.wallet,
			channel_manager: self.channel_manager,
			peer_manager: RwLock::new(None),
			keys_manager: self.keys_manager,
			liquidity_manager,
			config: self.config,
			logger: self.logger,
			// Fase 1 — penahan HTLC: mulai dengan registry / tabel kosong,
			// lalu muat ulang state yang dipersistensi (bila ada).
			hold_scids: RwLock::new(HashMap::new()),
			held_htlcs: Mutex::new(HashMap::new()),
			kv_store: Arc::clone(&self.kv_store),
			pending_jit_opens: Mutex::new(HashMap::new()),
			jit_scid_peers: Mutex::new(HashMap::new()),
			jit_intercepts: Mutex::new(HashMap::new()),
		};
		liquidity_source.restore_hold_state();
		Ok(liquidity_source)
	}
}

/// Satu entri registry hold-SCID: SCID intercept -> peer pemilik + delta
/// CLTV yang dipakai invoice hold peer itu (untuk perkiraan kedaluwarsa
/// HTLC tertahan — CLTV persis HTLC tidak diekspos `ChannelManager` ke sini).
#[derive(Debug, Clone)]
struct HoldScidEntry {
	counterparty_node_id: PublicKey,
	cltv_delta: u16,
}

/// Satu HTLC yang sedang ditahan untuk peer offline.
///
/// HTLC-nya sendiri hidup di `ChannelManager::pending_intercepted_htlcs`
/// (dipersistensi LDK); catatan ini hanya melacak *mengapa* ia ditahan dan
/// kapan ia harus dilepas / digagalkan.
#[derive(Debug, Clone)]
pub(crate) struct HeldHtlc {
	pub intercept_id: InterceptId,
	pub counterparty_node_id: PublicKey,
	pub channel_id: Option<ChannelId>,
	pub payment_hash: PaymentHash,
	pub amount_msat: u64,
	pub held_at_unix_secs: u64,
	/// Tinggi rantai saat HTLC ditahan (dari `ChannelManager::current_best_block`).
	pub held_at_height: u32,
	/// Delta CLTV invoice hold yang dipakai (dari registry hold-SCID).
	pub cltv_delta: u16,
}

impl HeldHtlc {
	/// Perkiraan tinggi kedaluwarsa HTLC: tinggi saat ditahan + delta invoice.
	/// (Perkiraan — HTLC ditahan di blok yang sama dengan pembayarannya, jadi
	/// selisihnya paling banter 1 blok.)
	pub(crate) fn expiry_height_estimate(&self) -> u32 {
		self.held_at_height.saturating_add(self.cltv_delta as u32)
	}
}

/// Tampilan publik satu HTLC tertahan (untuk `Node::list_held_htlcs` dan
/// endpoint `GET /held-htlcs` — pemicu FCM Fase 2 membaca ini).
#[derive(Debug, Clone)]
pub struct HeldHtlcInfo {
	/// Intercept ID HTLC tertahan (seperti ditetapkan `ChannelManager`).
	pub intercept_id: [u8; 32],
	/// Peer yang harus menerima HTLC ini begitu ia kembali online.
	pub counterparty_node_id: PublicKey,
	/// Channel yang akan dipakai untuk meneruskan, bila diketahui.
	pub channel_id: Option<ChannelId>,
	/// Payment hash HTLC.
	pub payment_hash: PaymentHash,
	/// Jumlah yang akan diteruskan, dalam millisatoshi.
	pub amount_msat: u64,
	/// Unix timestamp (detik) saat HTLC ditahan.
	pub held_at_unix_secs: u64,
	/// Tinggi rantai saat HTLC ditahan.
	pub held_at_height: u32,
	/// Delta CLTV invoice hold yang dipakai.
	pub cltv_delta: u16,
	/// Perkiraan tinggi kedaluwarsa (lihat `HeldHtlc::expiry_height_estimate`).
	pub expiry_height_estimate: u32,
	/// Umur penahan dalam blok (tinggi saat ini − tinggi saat ditahan).
	pub age_blocks: u32,
}

/// Snapshot state penahan untuk KV store (string heks agar tidak bergantung
/// pada impl Serialize tipe LDK).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedHoldState {
	#[serde(default)]
	hold_scids: Vec<PersistedHoldScid>,
	#[serde(default)]
	held_htlcs: Vec<PersistedHeldHtlc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedHoldScid {
	scid: u64,
	peer_hex: String,
	cltv_delta: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedHeldHtlc {
	intercept_id_hex: String,
	peer_hex: String,
	channel_id_hex: Option<String>,
	payment_hash_hex: String,
	amount_msat: u64,
	held_at_unix_secs: u64,
	held_at_height: u32,
	cltv_delta: u16,
}

fn hex_encode(bytes: &[u8]) -> String {
	bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

fn hex_decode_32(s: &str) -> Option<[u8; 32]> {
	let bytes = (0..s.len())
		.step_by(2)
		.map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
		.collect::<Option<Vec<u8>>>()?;
	bytes.try_into().ok()
}

/// `true` bila error berarti intercept id sudah tidak ada di
/// `ChannelManager::pending_intercepted_htlcs` — HTLC-nya sudah selesai di
/// level channel (diteruskan / digagalkan pengirim / force-close). Dipakai
/// untuk membersihkan catatan held yang basi.
fn is_intercept_not_found(err: &APIError) -> bool {
	matches!(err, APIError::APIMisuseError { err } if err.contains("not found"))
}

/// Satu pembukaan channel JIT yang menunggu retry: peer penerima,
/// nominal yang harus diteruskan, dan user_channel_id dari buy
/// request aslinya (wajib sama supaya state LSPS2 mengenali channel
/// yang akhirnya lahir).
#[derive(Debug, Clone)]
pub(crate) struct PendingJitOpen {
	amt_to_forward_msat: u64,
	user_channel_id: u128,
}

/// Satu HTLC intercept JIT (bukan hold-SCID) yang sedang menunggu
/// channel JIT lahir / HTLC diteruskan. Dicatat saat
/// `handle_htlc_intercepted` meneruskannya ke layanan LSPS2 supaya
/// sweeper auto-fail bisa mengenali intercept yang BUNTU: penerima
/// terbukti online tetapi channel tidak kunjung lahir dan HTLC tidak
/// diteruskan melewati batas konservatif (kasus lapangan 16 Des
/// 2026: invoice pulihan, HTLC tertahan delta 144 blok walau
/// penerima online pil hijau, harus dilepas manual operator).
/// Invoice tahan hold-SCID TIDAK dicatat di sini — penahan offline
/// tidak disentuh aturan ini.
#[derive(Debug, Clone)]
pub(crate) struct JitIntercept {
	intercept_id: InterceptId,
	intercept_scid: u64,
	/// Peer penerima dari buy request LSPS2 yang menerbitkan SCID
	/// ini; `None` bila buy request tidak dikenal proses ini (mis.
	/// invoice dibuat sebelum LSP restart) — tanpa peer yang dikenal,
	/// syarat "penerima terbukti online" tidak bisa dibuktikan dan
	/// auto-fail tidak berlaku (arah aman: tetap tertahan).
	peer: Option<PublicKey>,
	payment_hash: PaymentHash,
	amount_msat: u64,
	intercepted_at_unix_secs: u64,
	/// Sejak kapan sweeper melihat peer terhubung terus-menerus
	/// selagi HTLC ini masih tertahan; di-reset bila peer putus.
	/// Melindungi balapan klaim: penerima yang baru kembali online
	/// diberi masa tenggang penuh untuk channel JIT-nya lahir
	/// sebelum HTLC boleh di-fail-kan.
	peer_connected_since_unix_secs: Option<u64>,
}

/// Keputusan sweeper auto-fail untuk satu intercept JIT (fungsi
/// murni supaya bisa diuji unit tanpa node).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum JitAutofailDecision {
	/// Belum memenuhi syarat fail (terlalu muda / peer tidak dikenal /
	/// peer offline / masa tenggang online belum cukup).
	Wait,
	/// Buntu terbukti: fail-kan sekarang.
	Fail,
}

/// Syarat auto-fail intercept JIT buntu. Semua harus terpenuhi:
/// peer dikenal, umur intercept >= `bound_secs`, peer terhubung
/// terus-menerus >= `connected_grace_secs`, dan tidak ada channel
/// usable ke peer (channel usable berarti HTLC seharusnya sudah
/// diteruskan; bila ternyata masih tertahan, fail di level channel
/// akan menjawab not-found dan catatan dibersihkan — tetap aman).
/// `bound_secs == 0` mematikan aturan ini.
pub(crate) fn jit_autofail_decision(
	peer_known: bool, age_secs: u64, connected_for_secs: Option<u64>,
	has_usable_channel: bool, bound_secs: u64, connected_grace_secs: u64,
) -> JitAutofailDecision {
	if bound_secs == 0 || !peer_known || has_usable_channel {
		return JitAutofailDecision::Wait;
	}
	if age_secs < bound_secs {
		return JitAutofailDecision::Wait;
	}
	match connected_for_secs {
		Some(secs) if secs >= connected_grace_secs => JitAutofailDecision::Fail,
		_ => JitAutofailDecision::Wait,
	}
}

/// Masa tenggang peer-online untuk auto-fail: seperlima batas,
/// dijepit 5..=120 detik. Batas bawaan 600 detik -> tenggang 120
/// detik (channel JIT sah lahir dalam hitungan detik; retry
/// pembukaan berjalan tiap putaran loop operator).
pub(crate) fn jit_autofail_connected_grace_secs(bound_secs: u64) -> u64 {
	(bound_secs / 5).clamp(5, 120)
}

pub(crate) struct LiquiditySource<L: Deref>
where
	L::Target: LdkLogger,
{
	lsps1_client: Option<LSPS1Client>,
	lsps2_client: Option<LSPS2Client>,
	lsps2_service: Option<LSPS2Service>,
	wallet: Arc<Wallet>,
	channel_manager: Arc<ChannelManager>,
	peer_manager: RwLock<Option<Arc<PeerManager>>>,
	keys_manager: Arc<KeysManager>,
	liquidity_manager: Arc<LiquidityManager>,
	config: Arc<Config>,
	logger: L,
	// Fase 1 — penahan HTLC: registry hold-SCID (intercept SCID -> peer) dan
	// tabel HTLC yang sedang ditahan untuk peer offline. Keduanya
	// dipersistensi di KV store (namespace `hold`) — lihat `persist_hold_state`.
	hold_scids: RwLock<HashMap<u64, HoldScidEntry>>,
	held_htlcs: Mutex<HashMap<InterceptId, HeldHtlc>>,
	kv_store: Arc<DynStore>,
	// Pembukaan channel JIT LSPS2 yang gagal sesaat (peer penerima
	// belum terhubung / dana sesaat kurang / create_channel gagal)
	// saat HTLC di-intercept. Tanpa catatan ini kegagalan itu
	// permanen: state LSPS2 tetap PendingChannelOpen, HTLC tertahan
	// sampai CLTV-nya habis walau penerima sudah online lagi.
	// Di-retry berkala lewat `retry_pending_jit_opens`.
	pending_jit_opens: Mutex<HashMap<PublicKey, PendingJitOpen>>,
	// Auto-fail intercept JIT buntu: SCID intercept -> peer penerima
	// (dicatat saat buy request LSPS2) dan tabel intercept JIT yang
	// sedang menunggu channel lahir. Keduanya hanya di memori:
	// sesudah restart LSP, intercept lama tidak dikenal lagi dan
	// auto-fail tidak berlaku untuknya (arah aman; pelepas manual
	// operator tetap ada).
	jit_scid_peers: Mutex<HashMap<u64, PublicKey>>,
	jit_intercepts: Mutex<HashMap<InterceptId, JitIntercept>>,
}

impl<L: Deref> LiquiditySource<L>
where
	L::Target: LdkLogger,
{
	pub(crate) fn set_peer_manager(&self, peer_manager: Arc<PeerManager>) {
		*self.peer_manager.write().unwrap() = Some(peer_manager);
	}

	pub(crate) fn liquidity_manager(&self) -> Arc<LiquidityManager> {
		Arc::clone(&self.liquidity_manager)
	}

	pub(crate) fn get_lsps1_lsp_details(&self) -> Option<(PublicKey, SocketAddress)> {
		self.lsps1_client.as_ref().map(|s| (s.lsp_node_id, s.lsp_address.clone()))
	}

	pub(crate) fn get_lsps2_lsp_details(&self) -> Option<(PublicKey, SocketAddress)> {
		self.lsps2_client.as_ref().map(|s| (s.lsp_node_id, s.lsp_address.clone()))
	}

	pub(crate) fn lsps2_channel_needs_manual_broadcast(
		&self, counterparty_node_id: PublicKey, user_channel_id: u128,
	) -> bool {
		self.lsps2_service.as_ref().map_or(false, |lsps2_service| {
			lsps2_service.service_config.client_trusts_lsp
				&& self
					.liquidity_manager()
					.lsps2_service_handler()
					.and_then(|handler| {
						handler
							.channel_needs_manual_broadcast(user_channel_id, &counterparty_node_id)
							.ok()
					})
					.unwrap_or(false)
		})
	}

	pub(crate) fn lsps2_store_funding_transaction(
		&self, user_channel_id: u128, counterparty_node_id: PublicKey, funding_tx: Transaction,
	) {
		if self.lsps2_service.as_ref().map_or(false, |svc| !svc.service_config.client_trusts_lsp) {
			// Only necessary for client-trusts-LSP flow
			return;
		}

		let lsps2_service_handler = self.liquidity_manager.lsps2_service_handler();
		if let Some(handler) = lsps2_service_handler {
			handler
				.store_funding_transaction(user_channel_id, &counterparty_node_id, funding_tx)
				.unwrap_or_else(|e| {
					debug_assert!(false, "Failed to store funding transaction: {:?}", e);
					log_error!(self.logger, "Failed to store funding transaction: {:?}", e);
				});
		} else {
			log_error!(self.logger, "LSPS2 service handler is not available.");
		}
	}

	pub(crate) fn lsps2_funding_tx_broadcast_safe(
		&self, user_channel_id: u128, counterparty_node_id: PublicKey,
	) {
		if self.lsps2_service.as_ref().map_or(false, |svc| !svc.service_config.client_trusts_lsp) {
			// Only necessary for client-trusts-LSP flow
			return;
		}

		let lsps2_service_handler = self.liquidity_manager.lsps2_service_handler();
		if let Some(handler) = lsps2_service_handler {
			handler
				.set_funding_tx_broadcast_safe(user_channel_id, &counterparty_node_id)
				.unwrap_or_else(|e| {
					debug_assert!(
						false,
						"Failed to mark funding transaction safe to broadcast: {:?}",
						e
					);
					log_error!(
						self.logger,
						"Failed to mark funding transaction safe to broadcast: {:?}",
						e
					);
				});
		} else {
			log_error!(self.logger, "LSPS2 service handler is not available.");
		}
	}

	pub(crate) async fn handle_next_event(&self) {
		match self.liquidity_manager.next_event_async().await {
			LiquidityEvent::LSPS1Client(LSPS1ClientEvent::SupportedOptionsReady {
				request_id,
				counterparty_node_id,
				supported_options,
			}) => {
				if let Some(lsps1_client) = self.lsps1_client.as_ref() {
					if counterparty_node_id != lsps1_client.lsp_node_id {
						debug_assert!(
							false,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						log_error!(
							self.logger,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						return;
					}

					if let Some(sender) = lsps1_client
						.pending_opening_params_requests
						.lock()
						.unwrap()
						.remove(&request_id)
					{
						let response = LSPS1OpeningParamsResponse { supported_options };

						match sender.send(response) {
							Ok(()) => (),
							Err(_) => {
								log_error!(
									self.logger,
									"Failed to handle response for request {:?} from liquidity service",
									request_id
								);
							},
						}
					} else {
						debug_assert!(
							false,
							"Received response from liquidity service for unknown request."
						);
						log_error!(
							self.logger,
							"Received response from liquidity service for unknown request."
						);
					}
				} else {
					log_error!(
						self.logger,
						"Received unexpected LSPS1Client::SupportedOptionsReady event!"
					);
				}
			},
			LiquidityEvent::LSPS1Client(LSPS1ClientEvent::OrderCreated {
				request_id,
				counterparty_node_id,
				order_id,
				order,
				payment,
				channel,
			}) => {
				if let Some(lsps1_client) = self.lsps1_client.as_ref() {
					if counterparty_node_id != lsps1_client.lsp_node_id {
						debug_assert!(
							false,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						log_error!(
							self.logger,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						return;
					}

					if let Some(sender) = lsps1_client
						.pending_create_order_requests
						.lock()
						.unwrap()
						.remove(&request_id)
					{
						let response = LSPS1OrderStatus {
							order_id,
							order_params: order,
							payment_options: payment.into(),
							channel_state: channel,
						};

						match sender.send(response) {
							Ok(()) => (),
							Err(_) => {
								log_error!(
									self.logger,
									"Failed to handle response for request {:?} from liquidity service",
									request_id
								);
							},
						}
					} else {
						debug_assert!(
							false,
							"Received response from liquidity service for unknown request."
						);
						log_error!(
							self.logger,
							"Received response from liquidity service for unknown request."
						);
					}
				} else {
					log_error!(self.logger, "Received unexpected LSPS1Client::OrderCreated event!");
				}
			},
			LiquidityEvent::LSPS1Client(LSPS1ClientEvent::OrderStatus {
				request_id,
				counterparty_node_id,
				order_id,
				order,
				payment,
				channel,
			}) => {
				if let Some(lsps1_client) = self.lsps1_client.as_ref() {
					if counterparty_node_id != lsps1_client.lsp_node_id {
						debug_assert!(
							false,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						log_error!(
							self.logger,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						return;
					}

					if let Some(sender) = lsps1_client
						.pending_check_order_status_requests
						.lock()
						.unwrap()
						.remove(&request_id)
					{
						let response = LSPS1OrderStatus {
							order_id,
							order_params: order,
							payment_options: payment.into(),
							channel_state: channel,
						};

						match sender.send(response) {
							Ok(()) => (),
							Err(_) => {
								log_error!(
									self.logger,
									"Failed to handle response for request {:?} from liquidity service",
									request_id
								);
							},
						}
					} else {
						debug_assert!(
							false,
							"Received response from liquidity service for unknown request."
						);
						log_error!(
							self.logger,
							"Received response from liquidity service for unknown request."
						);
					}
				} else {
					log_error!(self.logger, "Received unexpected LSPS1Client::OrderStatus event!");
				}
			},
			LiquidityEvent::LSPS2Service(LSPS2ServiceEvent::GetInfo {
				request_id,
				counterparty_node_id,
				token,
			}) => {
				if let Some(lsps2_service_handler) =
					self.liquidity_manager.lsps2_service_handler().as_ref()
				{
					let service_config = if let Some(service_config) =
						self.lsps2_service.as_ref().map(|s| s.service_config.clone())
					{
						service_config
					} else {
						log_error!(self.logger, "Failed to handle LSPS2ServiceEvent as LSPS2 liquidity service was not configured.",);
						return;
					};

					if let Some(required) = service_config.require_token {
						if token != Some(required) {
							log_error!(
								self.logger,
								"Rejecting LSPS2 request {:?} from counterparty {} as the client provided an invalid token.",
								request_id,
								counterparty_node_id
							);
							lsps2_service_handler.invalid_token_provided(&counterparty_node_id, request_id.clone()).unwrap_or_else(|e| {
								debug_assert!(false, "Failed to reject LSPS2 request. This should never happen.");
								log_error!(
									self.logger,
									"Failed to reject LSPS2 request {:?} from counterparty {} due to: {:?}. This should never happen.",
									request_id,
									counterparty_node_id,
									e
								);
							});
							return;
						}
					}

					let valid_until = LSPSDateTime(Utc::now() + LSPS2_GETINFO_REQUEST_EXPIRY);
					let opening_fee_params = LSPS2RawOpeningFeeParams {
						min_fee_msat: service_config.min_channel_opening_fee_msat,
						proportional: service_config.channel_opening_fee_ppm,
						valid_until,
						min_lifetime: service_config.min_channel_lifetime,
						max_client_to_self_delay: service_config.max_client_to_self_delay,
						min_payment_size_msat: service_config.min_payment_size_msat,
						max_payment_size_msat: service_config.max_payment_size_msat,
					};

					let opening_fee_params_menu = vec![opening_fee_params];

					if let Err(e) = lsps2_service_handler.opening_fee_params_generated(
						&counterparty_node_id,
						request_id,
						opening_fee_params_menu,
					) {
						log_error!(
							self.logger,
							"Failed to handle generated opening fee params: {:?}",
							e
						);
					}
				} else {
					log_error!(self.logger, "Failed to handle LSPS2ServiceEvent as LSPS2 liquidity service was not configured.",);
					return;
				}
			},
			LiquidityEvent::LSPS2Service(LSPS2ServiceEvent::BuyRequest {
				request_id,
				counterparty_node_id,
				opening_fee_params: _,
				payment_size_msat,
			}) => {
				if let Some(lsps2_service_handler) =
					self.liquidity_manager.lsps2_service_handler().as_ref()
				{
					let service_config = if let Some(service_config) =
						self.lsps2_service.as_ref().map(|s| s.service_config.clone())
					{
						service_config
					} else {
						log_error!(self.logger, "Failed to handle LSPS2ServiceEvent as LSPS2 liquidity service was not configured.",);
						return;
					};

					let user_channel_id: u128 = rand::rng().random();
					let intercept_scid = self.channel_manager.get_intercept_scid();
					// Catat pemilik SCID ini supaya sweeper auto-fail
					// tahu peer penerima intercept JIT-nya kelak.
					self.jit_scid_peers
						.lock()
						.unwrap()
						.insert(intercept_scid, counterparty_node_id);

					if let Some(payment_size_msat) = payment_size_msat {
						// We already check this in `lightning-liquidity`, but better safe than
						// sorry.
						//
						// TODO: We might want to eventually send back an error here, but we
						// currently can't and have to trust `lightning-liquidity` is doing the
						// right thing.
						//
						// TODO: Eventually we also might want to make sure that we have sufficient
						// liquidity for the channel opening here.
						if payment_size_msat > service_config.max_payment_size_msat
							|| payment_size_msat < service_config.min_payment_size_msat
						{
							log_error!(
								self.logger,
								"Rejecting to handle LSPS2 buy request {:?} from counterparty {} as the client requested an invalid payment size.",
								request_id,
								counterparty_node_id
							);
							return;
						}
					}

					match lsps2_service_handler
						.invoice_parameters_generated(
							&counterparty_node_id,
							request_id,
							intercept_scid,
							LSPS2_CHANNEL_CLTV_EXPIRY_DELTA,
							service_config.client_trusts_lsp,
							user_channel_id,
						)
						.await
					{
						Ok(()) => {},
						Err(e) => {
							log_error!(
								self.logger,
								"Failed to provide invoice parameters: {:?}",
								e
							);
							return;
						},
					}
				} else {
					log_error!(self.logger, "Failed to handle LSPS2ServiceEvent as LSPS2 liquidity service was not configured.",);
					return;
				}
			},
			LiquidityEvent::LSPS2Service(LSPS2ServiceEvent::OpenChannel {
				their_network_key,
				amt_to_forward_msat,
				opening_fee_msat: _,
				user_channel_id,
				intercept_scid: _,
			}) => {
				if !self.try_open_jit_channel(
					their_network_key,
					amt_to_forward_msat,
					user_channel_id,
				) {
					// Gagal sesaat bukan akhir: catat untuk di-retry
					// berkala sampai peer penerima kembali / dana
					// cukup. Tanpa ini HTLC tertahan sampai CLTV
					// habis walau penerima sudah online lagi.
					self.pending_jit_opens.lock().unwrap().insert(
						their_network_key,
						PendingJitOpen { amt_to_forward_msat, user_channel_id },
					);
					log_info!(
						self.logger,
						"[jit] pembukaan channel JIT untuk {} tertunda, akan di-retry (forward {}msat)",
						their_network_key,
						amt_to_forward_msat
					);
				}
			},
			LiquidityEvent::LSPS2Client(LSPS2ClientEvent::OpeningParametersReady {
				request_id,
				counterparty_node_id,
				opening_fee_params_menu,
			}) => {
				if let Some(lsps2_client) = self.lsps2_client.as_ref() {
					if counterparty_node_id != lsps2_client.lsp_node_id {
						debug_assert!(
							false,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						log_error!(
							self.logger,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						return;
					}

					if let Some(sender) =
						lsps2_client.pending_fee_requests.lock().unwrap().remove(&request_id)
					{
						let response = LSPS2FeeResponse { opening_fee_params_menu };

						match sender.send(response) {
							Ok(()) => (),
							Err(_) => {
								log_error!(
									self.logger,
									"Failed to handle response for request {:?} from liquidity service",
									request_id
								);
							},
						}
					} else {
						debug_assert!(
							false,
							"Received response from liquidity service for unknown request."
						);
						log_error!(
							self.logger,
							"Received response from liquidity service for unknown request."
						);
					}
				} else {
					log_error!(
						self.logger,
						"Received unexpected LSPS2Client::OpeningParametersReady event!"
					);
				}
			},
			LiquidityEvent::LSPS2Client(LSPS2ClientEvent::InvoiceParametersReady {
				request_id,
				counterparty_node_id,
				intercept_scid,
				cltv_expiry_delta,
				..
			}) => {
				if let Some(lsps2_client) = self.lsps2_client.as_ref() {
					if counterparty_node_id != lsps2_client.lsp_node_id {
						debug_assert!(
							false,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						log_error!(
							self.logger,
							"Received response from unexpected LSP counterparty. This should never happen."
						);
						return;
					}

					if let Some(sender) =
						lsps2_client.pending_buy_requests.lock().unwrap().remove(&request_id)
					{
						let response = LSPS2BuyResponse { intercept_scid, cltv_expiry_delta };

						match sender.send(response) {
							Ok(()) => (),
							Err(_) => {
								log_error!(
									self.logger,
									"Failed to handle response for request {:?} from liquidity service",
									request_id
								);
							},
						}
					} else {
						debug_assert!(
							false,
							"Received response from liquidity service for unknown request."
						);
						log_error!(
							self.logger,
							"Received response from liquidity service for unknown request."
						);
					}
				} else {
					log_error!(
						self.logger,
						"Received unexpected LSPS2Client::InvoiceParametersReady event!"
					);
				}
			},
			e => {
				log_error!(self.logger, "Received unexpected liquidity event: {:?}", e);
			},
		}
	}

	pub(crate) async fn lsps1_request_opening_params(
		&self,
	) -> Result<LSPS1OpeningParamsResponse, Error> {
		let lsps1_client = self.lsps1_client.as_ref().ok_or(Error::LiquiditySourceUnavailable)?;

		let client_handler = self.liquidity_manager.lsps1_client_handler().ok_or_else(|| {
			log_error!(self.logger, "LSPS1 liquidity client was not configured.",);
			Error::LiquiditySourceUnavailable
		})?;

		let (request_sender, request_receiver) = oneshot::channel();
		{
			let mut pending_opening_params_requests_lock =
				lsps1_client.pending_opening_params_requests.lock().unwrap();
			let request_id = client_handler.request_supported_options(lsps1_client.lsp_node_id);
			pending_opening_params_requests_lock.insert(request_id, request_sender);
		}

		tokio::time::timeout(Duration::from_secs(LIQUIDITY_REQUEST_TIMEOUT_SECS), request_receiver)
			.await
			.map_err(|e| {
				log_error!(self.logger, "Liquidity request timed out: {}", e);
				Error::LiquidityRequestFailed
			})?
			.map_err(|e| {
				log_error!(self.logger, "Failed to handle response from liquidity service: {}", e);
				Error::LiquidityRequestFailed
			})
	}

	pub(crate) async fn lsps1_request_channel(
		&self, lsp_balance_sat: u64, client_balance_sat: u64, channel_expiry_blocks: u32,
		announce_channel: bool, refund_address: bitcoin::Address,
	) -> Result<LSPS1OrderStatus, Error> {
		let lsps1_client = self.lsps1_client.as_ref().ok_or(Error::LiquiditySourceUnavailable)?;
		let client_handler = self.liquidity_manager.lsps1_client_handler().ok_or_else(|| {
			log_error!(self.logger, "LSPS1 liquidity client was not configured.",);
			Error::LiquiditySourceUnavailable
		})?;

		let lsp_limits = self.lsps1_request_opening_params().await?.supported_options;
		let channel_size_sat = lsp_balance_sat + client_balance_sat;

		if channel_size_sat < lsp_limits.min_channel_balance_sat
			|| channel_size_sat > lsp_limits.max_channel_balance_sat
		{
			log_error!(
				self.logger,
				"Requested channel size of {}sat doesn't meet the LSP-provided limits (min: {}sat, max: {}sat).",
				channel_size_sat,
				lsp_limits.min_channel_balance_sat,
				lsp_limits.max_channel_balance_sat
			);
			return Err(Error::LiquidityRequestFailed);
		}

		if lsp_balance_sat < lsp_limits.min_initial_lsp_balance_sat
			|| lsp_balance_sat > lsp_limits.max_initial_lsp_balance_sat
		{
			log_error!(
				self.logger,
				"Requested LSP-side balance of {}sat doesn't meet the LSP-provided limits (min: {}sat, max: {}sat).",
				lsp_balance_sat,
				lsp_limits.min_initial_lsp_balance_sat,
				lsp_limits.max_initial_lsp_balance_sat
			);
			return Err(Error::LiquidityRequestFailed);
		}

		if client_balance_sat < lsp_limits.min_initial_client_balance_sat
			|| client_balance_sat > lsp_limits.max_initial_client_balance_sat
		{
			log_error!(
				self.logger,
				"Requested client-side balance of {}sat doesn't meet the LSP-provided limits (min: {}sat, max: {}sat).",
				client_balance_sat,
				lsp_limits.min_initial_client_balance_sat,
				lsp_limits.max_initial_client_balance_sat
			);
			return Err(Error::LiquidityRequestFailed);
		}

		let order_params = LSPS1OrderParams {
			lsp_balance_sat,
			client_balance_sat,
			required_channel_confirmations: lsp_limits.min_required_channel_confirmations,
			funding_confirms_within_blocks: lsp_limits.min_funding_confirms_within_blocks,
			channel_expiry_blocks,
			token: lsps1_client.token.clone(),
			announce_channel,
		};

		let (request_sender, request_receiver) = oneshot::channel();
		let request_id;
		{
			let mut pending_create_order_requests_lock =
				lsps1_client.pending_create_order_requests.lock().unwrap();
			request_id = client_handler.create_order(
				&lsps1_client.lsp_node_id,
				order_params.clone(),
				Some(refund_address),
			);
			pending_create_order_requests_lock.insert(request_id.clone(), request_sender);
		}

		let response = tokio::time::timeout(
			Duration::from_secs(LIQUIDITY_REQUEST_TIMEOUT_SECS),
			request_receiver,
		)
		.await
		.map_err(|e| {
			log_error!(self.logger, "Liquidity request with ID {:?} timed out: {}", request_id, e);
			Error::LiquidityRequestFailed
		})?
		.map_err(|e| {
			log_error!(self.logger, "Failed to handle response from liquidity service: {}", e);
			Error::LiquidityRequestFailed
		})?;

		if response.order_params != order_params {
			log_error!(
				self.logger,
				"Aborting LSPS1 request as LSP-provided parameters don't match our order. Expected: {:?}, Received: {:?}", order_params, response.order_params
			);
			return Err(Error::LiquidityRequestFailed);
		}

		Ok(response)
	}

	pub(crate) async fn lsps1_check_order_status(
		&self, order_id: LSPS1OrderId,
	) -> Result<LSPS1OrderStatus, Error> {
		let lsps1_client = self.lsps1_client.as_ref().ok_or(Error::LiquiditySourceUnavailable)?;
		let client_handler = self.liquidity_manager.lsps1_client_handler().ok_or_else(|| {
			log_error!(self.logger, "LSPS1 liquidity client was not configured.",);
			Error::LiquiditySourceUnavailable
		})?;

		let (request_sender, request_receiver) = oneshot::channel();
		{
			let mut pending_check_order_status_requests_lock =
				lsps1_client.pending_check_order_status_requests.lock().unwrap();
			let request_id = client_handler.check_order_status(&lsps1_client.lsp_node_id, order_id);
			pending_check_order_status_requests_lock.insert(request_id, request_sender);
		}

		let response = tokio::time::timeout(
			Duration::from_secs(LIQUIDITY_REQUEST_TIMEOUT_SECS),
			request_receiver,
		)
		.await
		.map_err(|e| {
			log_error!(self.logger, "Liquidity request timed out: {}", e);
			Error::LiquidityRequestFailed
		})?
		.map_err(|e| {
			log_error!(self.logger, "Failed to handle response from liquidity service: {}", e);
			Error::LiquidityRequestFailed
		})?;

		Ok(response)
	}

	pub(crate) async fn lsps2_receive_to_jit_channel(
		&self, amount_msat: u64, description: &Bolt11InvoiceDescription, expiry_secs: u32,
		max_total_lsp_fee_limit_msat: Option<u64>, payment_hash: Option<PaymentHash>,
	) -> Result<(Bolt11Invoice, u64), Error> {
		let fee_response = self.lsps2_request_opening_fee_params().await?;

		let (min_total_fee_msat, min_opening_params) = fee_response
			.opening_fee_params_menu
			.into_iter()
			.filter_map(|params| {
				if amount_msat < params.min_payment_size_msat
					|| amount_msat > params.max_payment_size_msat
				{
					log_debug!(self.logger,
						"Skipping LSP-offered JIT parameters as the payment of {}msat doesn't meet LSP limits (min: {}msat, max: {}msat)",
						amount_msat,
						params.min_payment_size_msat,
						params.max_payment_size_msat
					);
					None
				} else {
					compute_opening_fee(amount_msat, params.min_fee_msat, params.proportional as u64)
						.map(|fee| (fee, params))
				}
			})
			.min_by_key(|p| p.0)
			.ok_or_else(|| {
				log_error!(self.logger, "Failed to handle response from liquidity service",);
				Error::LiquidityRequestFailed
			})?;

		if let Some(max_total_lsp_fee_limit_msat) = max_total_lsp_fee_limit_msat {
			if min_total_fee_msat > max_total_lsp_fee_limit_msat {
				log_error!(self.logger,
					"Failed to request inbound JIT channel as LSP's requested total opening fee of {}msat exceeds our fee limit of {}msat",
					min_total_fee_msat, max_total_lsp_fee_limit_msat
				);
				return Err(Error::LiquidityFeeTooHigh);
			}
		}

		log_debug!(
			self.logger,
			"Choosing cheapest liquidity offer, will pay {}msat in total LSP fees",
			min_total_fee_msat
		);

		let buy_response =
			self.lsps2_send_buy_request(Some(amount_msat), min_opening_params).await?;
		let invoice = self.lsps2_create_jit_invoice(
			buy_response,
			Some(amount_msat),
			description,
			expiry_secs,
			payment_hash,
		)?;

		log_info!(self.logger, "JIT-channel invoice created: {}", invoice);
		Ok((invoice, min_total_fee_msat))
	}

	pub(crate) async fn lsps2_receive_variable_amount_to_jit_channel(
		&self, description: &Bolt11InvoiceDescription, expiry_secs: u32,
		max_proportional_lsp_fee_limit_ppm_msat: Option<u64>, payment_hash: Option<PaymentHash>,
	) -> Result<(Bolt11Invoice, u64), Error> {
		let fee_response = self.lsps2_request_opening_fee_params().await?;

		let (min_prop_fee_ppm_msat, min_opening_params) = fee_response
			.opening_fee_params_menu
			.into_iter()
			.map(|params| (params.proportional as u64, params))
			.min_by_key(|p| p.0)
			.ok_or_else(|| {
				log_error!(self.logger, "Failed to handle response from liquidity service",);
				Error::LiquidityRequestFailed
			})?;

		if let Some(max_proportional_lsp_fee_limit_ppm_msat) =
			max_proportional_lsp_fee_limit_ppm_msat
		{
			if min_prop_fee_ppm_msat > max_proportional_lsp_fee_limit_ppm_msat {
				log_error!(self.logger,
					"Failed to request inbound JIT channel as LSP's requested proportional opening fee of {} ppm msat exceeds our fee limit of {} ppm msat",
					min_prop_fee_ppm_msat,
					max_proportional_lsp_fee_limit_ppm_msat
				);
				return Err(Error::LiquidityFeeTooHigh);
			}
		}

		log_debug!(
			self.logger,
			"Choosing cheapest liquidity offer, will pay {}ppm msat in proportional LSP fees",
			min_prop_fee_ppm_msat
		);

		let buy_response = self.lsps2_send_buy_request(None, min_opening_params).await?;
		let invoice = self.lsps2_create_jit_invoice(
			buy_response,
			None,
			description,
			expiry_secs,
			payment_hash,
		)?;

		log_info!(self.logger, "JIT-channel invoice created: {}", invoice);
		Ok((invoice, min_prop_fee_ppm_msat))
	}

	async fn lsps2_request_opening_fee_params(&self) -> Result<LSPS2FeeResponse, Error> {
		let lsps2_client = self.lsps2_client.as_ref().ok_or(Error::LiquiditySourceUnavailable)?;

		let client_handler = self.liquidity_manager.lsps2_client_handler().ok_or_else(|| {
			log_error!(self.logger, "Liquidity client was not configured.",);
			Error::LiquiditySourceUnavailable
		})?;

		let (fee_request_sender, fee_request_receiver) = oneshot::channel();
		{
			let mut pending_fee_requests_lock = lsps2_client.pending_fee_requests.lock().unwrap();
			let request_id = client_handler
				.request_opening_params(lsps2_client.lsp_node_id, lsps2_client.token.clone());
			pending_fee_requests_lock.insert(request_id, fee_request_sender);
		}

		tokio::time::timeout(
			Duration::from_secs(LIQUIDITY_REQUEST_TIMEOUT_SECS),
			fee_request_receiver,
		)
		.await
		.map_err(|e| {
			log_error!(self.logger, "Liquidity request timed out: {}", e);
			Error::LiquidityRequestFailed
		})?
		.map_err(|e| {
			log_error!(self.logger, "Failed to handle response from liquidity service: {}", e);
			Error::LiquidityRequestFailed
		})
	}

	async fn lsps2_send_buy_request(
		&self, amount_msat: Option<u64>, opening_fee_params: LSPS2OpeningFeeParams,
	) -> Result<LSPS2BuyResponse, Error> {
		let lsps2_client = self.lsps2_client.as_ref().ok_or(Error::LiquiditySourceUnavailable)?;

		let client_handler = self.liquidity_manager.lsps2_client_handler().ok_or_else(|| {
			log_error!(self.logger, "Liquidity client was not configured.",);
			Error::LiquiditySourceUnavailable
		})?;

		let (buy_request_sender, buy_request_receiver) = oneshot::channel();
		{
			let mut pending_buy_requests_lock = lsps2_client.pending_buy_requests.lock().unwrap();
			let request_id = client_handler
				.select_opening_params(lsps2_client.lsp_node_id, amount_msat, opening_fee_params)
				.map_err(|e| {
					log_error!(
						self.logger,
						"Failed to send buy request to liquidity service: {:?}",
						e
					);
					Error::LiquidityRequestFailed
				})?;
			pending_buy_requests_lock.insert(request_id, buy_request_sender);
		}

		let buy_response = tokio::time::timeout(
			Duration::from_secs(LIQUIDITY_REQUEST_TIMEOUT_SECS),
			buy_request_receiver,
		)
		.await
		.map_err(|e| {
			log_error!(self.logger, "Liquidity request timed out: {}", e);
			Error::LiquidityRequestFailed
		})?
		.map_err(|e| {
			log_error!(self.logger, "Failed to handle response from liquidity service: {:?}", e);
			Error::LiquidityRequestFailed
		})?;

		Ok(buy_response)
	}

	fn lsps2_create_jit_invoice(
		&self, buy_response: LSPS2BuyResponse, amount_msat: Option<u64>,
		description: &Bolt11InvoiceDescription, expiry_secs: u32,
		payment_hash: Option<PaymentHash>,
	) -> Result<Bolt11Invoice, Error> {
		let lsps2_client = self.lsps2_client.as_ref().ok_or(Error::LiquiditySourceUnavailable)?;

		// LSPS2 requires min_final_cltv_expiry_delta to be at least 2 more than usual.
		let min_final_cltv_expiry_delta = MIN_FINAL_CLTV_EXPIRY_DELTA + 2;
		let (payment_hash, payment_secret) = match payment_hash {
			Some(payment_hash) => {
				let payment_secret = self
					.channel_manager
					.create_inbound_payment_for_hash(
						payment_hash,
						amount_msat,
						expiry_secs,
						Some(min_final_cltv_expiry_delta),
					)
					.map_err(|e| {
						log_error!(self.logger, "Failed to register inbound payment: {:?}", e);
						Error::InvoiceCreationFailed
					})?;
				(payment_hash, payment_secret)
			},
			None => self
				.channel_manager
				.create_inbound_payment(amount_msat, expiry_secs, Some(min_final_cltv_expiry_delta))
				.map_err(|e| {
					log_error!(self.logger, "Failed to register inbound payment: {:?}", e);
					Error::InvoiceCreationFailed
				})?,
		};

		let route_hint = RouteHint(vec![RouteHintHop {
			src_node_id: lsps2_client.lsp_node_id,
			short_channel_id: buy_response.intercept_scid,
			fees: RoutingFees { base_msat: 0, proportional_millionths: 0 },
			cltv_expiry_delta: buy_response.cltv_expiry_delta as u16,
			htlc_minimum_msat: None,
			htlc_maximum_msat: None,
		}]);

		let payment_hash = sha256::Hash::from_slice(&payment_hash.0).map_err(|e| {
			log_error!(self.logger, "Invalid payment hash: {:?}", e);
			Error::InvoiceCreationFailed
		})?;

		let currency = self.config.network.into();
		let mut invoice_builder = InvoiceBuilder::new(currency)
			.invoice_description(description.clone())
			.payment_hash(payment_hash)
			.payment_secret(payment_secret)
			.current_timestamp()
			.min_final_cltv_expiry_delta(min_final_cltv_expiry_delta.into())
			.expiry_time(Duration::from_secs(expiry_secs.into()))
			.private_route(route_hint);

		if let Some(amount_msat) = amount_msat {
			invoice_builder = invoice_builder.amount_milli_satoshis(amount_msat).basic_mpp();
		}

		invoice_builder
			.build_signed(|hash| {
				Secp256k1::new()
					.sign_ecdsa_recoverable(hash, &self.keys_manager.get_node_secret_key())
			})
			.map_err(|e| {
				log_error!(self.logger, "Failed to build and sign invoice: {}", e);
				Error::InvoiceCreationFailed
			})
	}

	pub(crate) async fn handle_channel_ready(
		&self, user_channel_id: u128, channel_id: &ChannelId, counterparty_node_id: &PublicKey,
	) {
		if let Some(lsps2_service_handler) = self.liquidity_manager.lsps2_service_handler() {
			if let Err(e) = lsps2_service_handler
				.channel_ready(user_channel_id, channel_id, counterparty_node_id)
				.await
			{
				log_error!(
					self.logger,
					"LSPS2 service failed to handle ChannelReady event: {:?}",
					e
				);
			}
		}
	}

	// =====================================================================
	// Fase 1 — penahan HTLC.
	//
	// Registry hold-SCID + tabel HTLC tertahan hidup di sini (bukan hanya di
	// memori: keduanya dipersistensi ke KV store pada tiap perubahan, dan
	// dimuat ulang saat `build()` — registry yang hilang saat restart adalah
	// celah yang terbukti hidup di uji regtest 10 Des 2026).
	// =====================================================================

	fn hold_state_snapshot(&self) -> PersistedHoldState {
		let hold_scids = self
			.hold_scids
			.read()
			.unwrap()
			.iter()
			.map(|(scid, e)| PersistedHoldScid {
				scid: *scid,
				peer_hex: e.counterparty_node_id.to_string(),
				cltv_delta: e.cltv_delta,
			})
			.collect();
		let held_htlcs = self
			.held_htlcs
			.lock()
			.unwrap()
			.values()
			.map(|h| PersistedHeldHtlc {
				intercept_id_hex: hex_encode(&h.intercept_id.0),
				peer_hex: h.counterparty_node_id.to_string(),
				channel_id_hex: h.channel_id.map(|c| hex_encode(&c.0)),
				payment_hash_hex: hex_encode(&h.payment_hash.0),
				amount_msat: h.amount_msat,
				held_at_unix_secs: h.held_at_unix_secs,
				held_at_height: h.held_at_height,
				cltv_delta: h.cltv_delta,
			})
			.collect();
		PersistedHoldState { hold_scids, held_htlcs }
	}

	/// Tulis snapshot state penahan ke KV store. Best-effort: kegagalan
	/// persistensi tidak menggagalkan operasi penahan itu sendiri (HTLC tetap
	/// tertahan di `ChannelManager`), tapi dicatat keras supaya operator tahu
	/// restart berikutnya akan kehilangan registry.
	fn persist_hold_state(&self) {
		let state = self.hold_state_snapshot();
		let bytes = match serde_json::to_vec(&state) {
			Ok(b) => b,
			Err(e) => {
				log_error!(self.logger, "[hold] GAGAL serialisasi state penahan: {:?}", e);
				return;
			},
		};
		if let Err(e) = KVStoreSync::write(
			&*self.kv_store,
			HOLD_PERSIST_PRIMARY_NAMESPACE,
			HOLD_PERSIST_SECONDARY_NAMESPACE,
			HOLD_PERSIST_KEY,
			bytes,
		) {
			log_error!(
				self.logger,
				"[hold] GAGAL mempersistensi state penahan: {:?} (state tetap di memori; restart akan kehilangan registry)",
				e
			);
		}
	}

	/// Muat state penahan dari KV store (dipanggil sekali saat `build()`).
	/// State tidak ada / rusak -> mulai kosong (HTLC di `ChannelManager`
	/// tetap selamat; pelepas normal tidak bisa jalan sampai ada hold baru,
	/// tapi pelepas eksplisit per-ID tetap bisa).
	fn restore_hold_state(&self) {
		let bytes = match KVStoreSync::read(
			&*self.kv_store,
			HOLD_PERSIST_PRIMARY_NAMESPACE,
			HOLD_PERSIST_SECONDARY_NAMESPACE,
			HOLD_PERSIST_KEY,
		) {
			Ok(b) => b,
			Err(e) if e.kind() == lightning::io::ErrorKind::NotFound => {
				log_info!(self.logger, "[hold] tidak ada state penahan tersimpan; mulai kosong");
				return;
			},
			Err(e) => {
				log_error!(
					self.logger,
					"[hold] GAGAL membaca state penahan: {:?}; mulai kosong",
					e
				);
				return;
			},
		};
		let state: PersistedHoldState = match serde_json::from_slice(&bytes) {
			Ok(s) => s,
			Err(e) => {
				log_error!(
					self.logger,
					"[hold] state penahan tersimpan RUSAK (JSON tidak bisa dibaca: {:?}); mulai kosong",
					e
				);
				return;
			},
		};
		let mut scids = self.hold_scids.write().unwrap();
		let mut held = self.held_htlcs.lock().unwrap();
		for e in state.hold_scids {
			match PublicKey::from_str(&e.peer_hex) {
				Ok(peer) => {
					scids.insert(
						e.scid,
						HoldScidEntry { counterparty_node_id: peer, cltv_delta: e.cltv_delta },
					);
				},
				Err(_) => {
					log_error!(
						self.logger,
						"[hold] entri hold-SCID tersimpan rusak (peer_hex tidak valid): {}",
						e.peer_hex
					);
				},
			}
		}
		for h in state.held_htlcs {
			let (Some(intercept_id), Some(peer), Some(payment_hash)) = (
				hex_decode_32(&h.intercept_id_hex).map(InterceptId),
				PublicKey::from_str(&h.peer_hex).ok(),
				hex_decode_32(&h.payment_hash_hex).map(PaymentHash),
			) else {
				log_error!(
					self.logger,
					"[hold] entri HTLC tertahan tersimpan rusak (id tidak valid); dilewati"
				);
				continue;
			};
			let channel_id = match h.channel_id_hex {
				Some(hex) => match hex_decode_32(&hex) {
					Some(id) => Some(ChannelId(id)),
					None => {
						log_error!(
							self.logger,
							"[hold] entri HTLC tertahan tersimpan rusak (channel_id tidak valid); dilewati"
						);
						continue;
					},
				},
				None => None,
			};
			held.insert(
				intercept_id,
				HeldHtlc {
					intercept_id,
					counterparty_node_id: peer,
					channel_id,
					payment_hash,
					amount_msat: h.amount_msat,
					held_at_unix_secs: h.held_at_unix_secs,
					held_at_height: h.held_at_height,
					cltv_delta: h.cltv_delta,
				},
			);
		}
		log_info!(
			self.logger,
			"[hold] state penahan dipulihkan: {} hold-SCID, {} HTLC tertahan",
			scids.len(),
			held.len()
		);
	}

	// Issue a fresh intercept SCID for `counterparty_node_id` and register
	// it as a hold-SCID with the given invoice CLTV delta. Invoices carrying
	// this SCID in their route hint will be intercepted by this node instead
	// of forwarded.
	pub(crate) fn register_hold_scid(
		&self, counterparty_node_id: PublicKey, cltv_delta: u16,
	) -> u64 {
		let scid = self.channel_manager.get_intercept_scid();
		self.hold_scids.write().unwrap().insert(
			scid,
			HoldScidEntry { counterparty_node_id, cltv_delta },
		);
		self.persist_hold_state();
		log_info!(
			self.logger,
			"[hold] hold-SCID {} registered for peer {} (cltv_delta={})",
			scid,
			counterparty_node_id,
			cltv_delta
		);
		scid
	}

	/// Idempotent: kembalikan hold-SCID peer bila sudah ada, atau daftarkan
	/// yang baru (delta target) bila belum. Dipakai loop event saat channel
	/// peer menjadi Ready, supaya tiap peer ber-channel selalu punya
	/// hold-SCID — penerima mengambilnya lewat `GET /hold-scid/<node_id>`.
	pub(crate) fn ensure_hold_scid(&self, counterparty_node_id: PublicKey) -> u64 {
		if let Some((scid, _)) = self.get_hold_scid(&counterparty_node_id) {
			return scid;
		}
		self.register_hold_scid(counterparty_node_id, HOLD_CLTV_DELTA_TARGET)
	}

	/// Hold-SCID peer beserta delta CLTV-nya, bila sudah terdaftar.
	pub(crate) fn get_hold_scid(
		&self, counterparty_node_id: &PublicKey,
	) -> Option<(u64, u16)> {
		self.hold_scids
			.read()
			.unwrap()
			.iter()
			.find(|(_, e)| &e.counterparty_node_id == counterparty_node_id)
			.map(|(scid, e)| (*scid, e.cltv_delta))
	}

	/// Seluruh registry hold-SCID: (scid, peer, cltv_delta).
	pub(crate) fn list_hold_scids(&self) -> Vec<(u64, PublicKey, u16)> {
		self.hold_scids
			.read()
			.unwrap()
			.iter()
			.map(|(scid, e)| (*scid, e.counterparty_node_id, e.cltv_delta))
			.collect()
	}

	// Is the peer currently connected (handshake complete)?
	pub(crate) fn peer_is_connected(&self, counterparty_node_id: &PublicKey) -> bool {
		match self.peer_manager.read().unwrap().as_ref() {
			Some(peer_manager) => {
				peer_manager.peer_by_node_id(counterparty_node_id).is_some()
			},
			// No peer manager yet: treat as offline (hold is the safe direction;
			// the release loop retries once the peer is back).
			None => false,
		}
	}

	/// Snapshot of all HTLCs currently held for offline peers.
	/// This is the observability surface the FCM trigger will be built on
	/// (production should also add a push event; polling this list from the
	/// server loop is enough for now).
	pub(crate) fn list_held_htlcs(&self) -> Vec<HeldHtlcInfo> {
		let height = self.channel_manager.current_best_block().height;
		self.held_htlcs
			.lock()
			.unwrap()
			.values()
			.map(|h| HeldHtlcInfo {
				intercept_id: h.intercept_id.0,
				counterparty_node_id: h.counterparty_node_id,
				channel_id: h.channel_id,
				payment_hash: h.payment_hash,
				amount_msat: h.amount_msat,
				held_at_unix_secs: h.held_at_unix_secs,
				held_at_height: h.held_at_height,
				cltv_delta: h.cltv_delta,
				expiry_height_estimate: h.expiry_height_estimate(),
				age_blocks: height.saturating_sub(h.held_at_height),
			})
			.collect()
	}

	/// Forward every HTLC held for `counterparty_node_id` through its
	/// (usable) channel. Returns `(released_payment_hashes, error_strings)`.
	/// A forward that fails with ChannelUnavailable keeps the HTLC held (LDK
	/// only removes it from `pending_intercepted_htlcs` on success), so the
	/// release loop can retry. A forward that fails with "not found" means
	/// the HTLC already resolved at channel level — its stale record is
	/// dropped instead (see `is_intercept_not_found`).
	pub(crate) fn release_held_htlcs_for_peer(
		&self, counterparty_node_id: &PublicKey,
	) -> (Vec<PaymentHash>, Vec<String>) {
		let mut released = Vec::new();
		let mut errors = Vec::new();
		let mut changed = false;
		// Resolve the (currently usable) channel fresh at release time.
		let channel_id = self
			.channel_manager
			.list_channels_with_counterparty(counterparty_node_id)
			.into_iter()
			.find(|c| c.is_usable)
			.map(|c| c.channel_id);
		let Some(channel_id) = channel_id else {
			errors.push(format!(
				"no usable channel to peer {} (held HTLCs stay held)",
				counterparty_node_id
			));
			return (released, errors);
		};
		let held: Vec<HeldHtlc> = self
			.held_htlcs
			.lock()
			.unwrap()
			.values()
			.filter(|h| &h.counterparty_node_id == counterparty_node_id)
			.cloned()
			.collect();
		for h in held {
			match self.channel_manager.forward_intercepted_htlc(
				h.intercept_id,
				&channel_id,
				h.counterparty_node_id,
				h.amount_msat,
			) {
				Ok(()) => {
					self.held_htlcs.lock().unwrap().remove(&h.intercept_id);
					changed = true;
					released.push(h.payment_hash);
					log_info!(
						self.logger,
						"[hold] HTLC RELEASED intercept_id={:?} peer={} amount_msat={}",
						h.intercept_id.0,
						h.counterparty_node_id,
						h.amount_msat
					);
				},
				Err(e) => {
					if is_intercept_not_found(&e) {
						self.held_htlcs.lock().unwrap().remove(&h.intercept_id);
						changed = true;
						log_info!(
							self.logger,
							"[hold] HTLC {:?} sudah tidak tertahan di channel (not found); catatan dibersihkan",
							h.intercept_id.0
						);
					} else {
						let msg = format!(
							"forward_intercepted_htlc failed for {:?}: {:?} (stays held)",
							h.intercept_id.0, e
						);
						log_info!(self.logger, "[hold] {}", msg);
						errors.push(msg);
					}
				},
			}
		}
		if changed {
			self.persist_hold_state();
		}
		(released, errors)
	}

	/// Forward satu HTLC tertahan berdasarkan intercept_id + peer + amount
	/// yang dicatat operator (dipakai endpoint `/release-one`, juga berguna
	/// pasca-restart bila catatan held sempat hilang: HTLC-nya sendiri selamat
	/// di `ChannelManager`).
	/// Mengembalikan payment hash HTLC bila catatannya masih ada.
	pub(crate) fn release_held_htlc_by_id(
		&self, intercept_id: InterceptId, counterparty_node_id: &PublicKey, amount_msat: u64,
	) -> Result<Option<PaymentHash>, String> {
		let channel_id = self
			.channel_manager
			.list_channels_with_counterparty(counterparty_node_id)
			.into_iter()
			.find(|c| c.is_usable)
			.map(|c| c.channel_id);
		let Some(channel_id) = channel_id else {
			return Err(format!(
				"no usable channel to peer {} (HTLC stays held)",
				counterparty_node_id
			));
		};
		match self.channel_manager.forward_intercepted_htlc(
			intercept_id,
			&channel_id,
			*counterparty_node_id,
			amount_msat,
		) {
			Ok(()) => {
				// Hapus juga dari tabel held bila masih ada.
				let payment_hash = self
					.held_htlcs
					.lock()
					.unwrap()
					.remove(&intercept_id)
					.map(|h| h.payment_hash);
				self.persist_hold_state();
				log_info!(
					self.logger,
					"[hold] HTLC RELEASED-BY-ID intercept_id={:?} peer={} amount_msat={}",
					intercept_id.0,
					counterparty_node_id,
					amount_msat
				);
				Ok(payment_hash)
			},
			Err(e) => {
				if is_intercept_not_found(&e) {
					self.held_htlcs.lock().unwrap().remove(&intercept_id);
					self.persist_hold_state();
					Err("intercept id not found — HTLC sudah selesai di level channel (catatan dibersihkan)".to_string())
				} else {
					Err(format!("forward_intercepted_htlc failed: {:?}", e))
				}
			},
		}
	}

	/// Gagalkan (fail-back eksplisit) HTLC tertahan yang anggaran CLTV-nya
	/// habis: `current_height >= expiry_estimate - HOLD_FAIL_MARGIN_BLOCKS`.
	///
	/// Ini SATU-SATUNYA jalan fail-back yang terbukti ada — uji regtest
	/// 10 Des 2026 membuktikan HTLC intercept tidak di-fail-back otomatis
	/// oleh LDK (ditahan 111 blok melewati CLTV akhir tanpa fail-back).
	///
	/// Mengembalikan `(failed_payment_hashes, dropped_stale_payment_hashes,
	/// errors)`. Entri yang `fail`-nya menjawab "not found" sudah selesai di
	/// level channel (mis. pengirim menggagalkannya sendiri) — catatannya
	/// dibuang, bukan dihitung gagal.
	pub(crate) fn fail_overdue_held_htlcs(
		&self, current_height: u32,
	) -> (Vec<PaymentHash>, Vec<PaymentHash>, Vec<String>) {
		let mut failed = Vec::new();
		let mut dropped = Vec::new();
		let mut errors = Vec::new();
		let mut changed = false;
		let held: Vec<HeldHtlc> =
			self.held_htlcs.lock().unwrap().values().cloned().collect();
		for h in held {
			let fail_at =
				h.expiry_height_estimate().saturating_sub(HOLD_FAIL_MARGIN_BLOCKS);
			if current_height < fail_at {
				continue;
			}
			match self.channel_manager.fail_intercepted_htlc(h.intercept_id) {
				Ok(()) => {
					self.held_htlcs.lock().unwrap().remove(&h.intercept_id);
					changed = true;
					failed.push(h.payment_hash);
					log_info!(
						self.logger,
						"[hold] HTLC FAILED (anggaran CLTV habis) intercept_id={:?} peer={} amount_msat={} height={} expiry_estimate={}",
						h.intercept_id.0,
						h.counterparty_node_id,
						h.amount_msat,
						current_height,
						h.expiry_height_estimate()
					);
				},
				Err(e) => {
					if is_intercept_not_found(&e) {
						self.held_htlcs.lock().unwrap().remove(&h.intercept_id);
						changed = true;
						dropped.push(h.payment_hash);
						log_info!(
							self.logger,
							"[hold] HTLC {:?} sudah tidak tertahan di channel (not found); catatan dibersihkan",
							h.intercept_id.0
						);
					} else {
						let msg = format!(
							"fail_intercepted_htlc failed for {:?}: {:?} (stays held)",
							h.intercept_id.0, e
						);
						log_info!(self.logger, "[hold] {}", msg);
						errors.push(msg);
					}
				},
			}
		}
		if changed {
			self.persist_hold_state();
		}
		(failed, dropped, errors)
	}

	/// Buang semua catatan HTLC tertahan untuk `counterparty_node_id`
	/// (dipakai saat channel ke peer itu tertutup — HTLC tidak lagi bisa
	/// diteruskan; penyelesaiannya diserahkan ke pengirim / on-chain).
	/// Mengembalikan payment hash catatan yang dibuang.
	pub(crate) fn drop_held_htlcs_for_peer(
		&self, counterparty_node_id: &PublicKey,
	) -> Vec<PaymentHash> {
		let mut dropped = Vec::new();
		{
			let mut held = self.held_htlcs.lock().unwrap();
			held.retain(|_, h| {
				if &h.counterparty_node_id == counterparty_node_id {
					dropped.push(h.payment_hash);
					false
				} else {
					true
				}
			});
		}
		if !dropped.is_empty() {
			self.persist_hold_state();
			log_info!(
				self.logger,
				"[hold] {} catatan HTLC tertahan dibuang untuk peer {} (channel tertutup)",
				dropped.len(),
				counterparty_node_id
			);
		}
		dropped
	}

	/// Fase 1 — buang catatan HTLC tertahan berdasarkan intercept id
	/// (dipakai `Node::fail_held_htlc`: HTLC sudah digagalkan di level
	/// channel lewat endpoint fail-cepat, catatannya tidak boleh
	/// tertinggal di `/held-htlcs` — tanpa ini catatan basi bertahan
	/// sampai sweeper / reconnect berikutnya).
	pub(crate) fn drop_held_htlcs_by_ids(&self, intercept_ids: &[InterceptId]) -> usize {
		let mut dropped = 0;
		{
			let mut held = self.held_htlcs.lock().unwrap();
			for id in intercept_ids {
				if held.remove(id).is_some() {
					dropped += 1;
				}
			}
		}
		if dropped > 0 {
			self.persist_hold_state();
			log_info!(
				self.logger,
				"[hold] {} catatan HTLC tertahan dibuang (digagalkan via fail-cepat)",
				dropped
			);
		}
		dropped
	}


	/// Coba buka channel JIT LSPS2 untuk `their_network_key`.
	/// `true` bila `create_channel` diterima; `false` bila gagal
	/// sesaat (peer belum terhubung, dana sesaat kurang, atau
	/// `create_channel` menolak) — pemanggil wajib mencatatnya ke
	/// `pending_jit_opens` supaya di-retry, bukan menyerah.
	fn try_open_jit_channel(
		&self, their_network_key: PublicKey, amt_to_forward_msat: u64, user_channel_id: u128,
	) -> bool {
			if self.liquidity_manager.lsps2_service_handler().is_none() {
				log_error!(self.logger, "Failed to handle LSPS2ServiceEvent as LSPS2 liquidity service was not configured.",);
				return false;
			};

			let service_config = if let Some(service_config) =
				self.lsps2_service.as_ref().map(|s| s.service_config.clone())
			{
				service_config
			} else {
				log_error!(self.logger, "Failed to handle LSPS2ServiceEvent as LSPS2 liquidity service was not configured.",);
				return false;
			};

			let init_features = if let Some(peer_manager) =
				self.peer_manager.read().unwrap().as_ref()
			{
				// Fail if we're not connected to the prospective channel partner.
				if let Some(peer) = peer_manager.peer_by_node_id(&their_network_key) {
					peer.init_features
				} else {
					log_error!(
						self.logger,
						"Failed to open LSPS2 channel to {} due to peer not being not connected.",
						their_network_key,
					);
					return false;
				}
			} else {
				debug_assert!(false, "Failed to handle LSPS2ServiceEvent as peer manager isn't available. This should never happen.",);
				log_error!(self.logger, "Failed to handle LSPS2ServiceEvent as peer manager isn't available. This should never happen.",);
				return false;
			};

			// Fail if we have insufficient onchain funds available.
			let over_provisioning_msat = (amt_to_forward_msat
				* service_config.channel_over_provisioning_ppm as u64)
				/ 1_000_000;
			// [PROBE-REPRO] fixed headroom for the 1000-sat anchor reserve + commitment-fee reservations,
			// which the purely proportional over-provisioning cannot cover for small/medium payments.
			let channel_amount_sats =
				(amt_to_forward_msat + over_provisioning_msat + 2_500_000) / 1000;
			// Raise the channel size to the configured JIT floor, if any: on
			// small channels the commitment-fee reservation (which scales with
			// the feerate estimator) can eat the entire forward headroom,
			// leaving nothing to forward the initial payment with.
			let channel_amount_sats =
				channel_amount_sats.max(service_config.min_jit_channel_size_msat / 1000);
			let cur_anchor_reserve_sats =
				total_anchor_channels_reserve_sats(&self.channel_manager, &self.config);
			let spendable_amount_sats =
				self.wallet.get_spendable_amount_sats(cur_anchor_reserve_sats).unwrap_or(0);
			let required_funds_sats = channel_amount_sats
				+ self.config.anchor_channels_config.as_ref().map_or(0, |c| {
					if init_features.supports_anchors_zero_fee_htlc_tx()
						&& !c.trusted_peers_no_reserve.contains(&their_network_key)
					{
						c.per_channel_reserve_sats
					} else {
						0
					}
				});
			if spendable_amount_sats < required_funds_sats {
				log_error!(self.logger,
					"Unable to create channel due to insufficient funds. Available: {}sats, Required: {}sats",
					spendable_amount_sats, required_funds_sats
				);
				return false;
			}

			let mut config = self.channel_manager.get_current_config().clone();

			// We set these LSP-specific values during Node building, here we're making sure it's actually set.
			debug_assert_eq!(
				config
					.channel_handshake_config
					.max_inbound_htlc_value_in_flight_percent_of_channel,
				100
			);
			debug_assert!(config.accept_forwards_to_priv_channels);

			// We set the forwarding fee to 0 for now as we're getting paid by the channel fee.
			//
			// TODO: revisit this decision eventually.
			config.channel_config.forwarding_fee_base_msat = 0;
			config.channel_config.forwarding_fee_proportional_millionths = 0;

			match self.channel_manager.create_channel(
				their_network_key,
				channel_amount_sats,
				0,
				user_channel_id,
				None,
				Some(config),
			) {
				Ok(_) => {},
				Err(e) => {
					log_error!(
						self.logger,
						"Failed to open LSPS2 channel to {}: {:?}",
						their_network_key,
						e
					);
					return false;
				},
			}
		true
	}

	/// Retry semua pembukaan channel JIT yang tertunda dan peer-nya
	/// sudah terhubung lagi. Mengembalikan jumlah yang berhasil
	/// dibuka pada putaran ini. Dipanggil berkala oleh operator
	/// (loop lsp_server), seirama auto-release HTLC tertahan.
	pub(crate) fn retry_pending_jit_opens(&self) -> usize {
		let pending: Vec<(PublicKey, PendingJitOpen)> = self
			.pending_jit_opens
			.lock()
			.unwrap()
			.iter()
			.map(|(k, v)| (*k, v.clone()))
			.collect();
		let mut opened = 0;
		for (peer, req) in pending {
			if !self.peer_is_connected(&peer) {
				continue;
			}
			if self.try_open_jit_channel(peer, req.amt_to_forward_msat, req.user_channel_id) {
				self.pending_jit_opens.lock().unwrap().remove(&peer);
				opened += 1;
				log_info!(
					self.logger,
					"[jit] channel JIT tertunda akhirnya dibuka untuk peer {} (forward {}msat)",
					peer,
					req.amt_to_forward_msat
				);
			}
		}
		opened
	}


	/// Sapuan auto-fail intercept JIT buntu (dipanggil berkala dari
	/// loop operator, seirama retry pembukaan JIT). HTLC intercept
	/// JIT yang penerima-nya terbukti online terus-menerus melewati
	/// masa tenggang, umurnya melewati `bound_secs`, dan channel
	/// JIT-nya tidak kunjung lahir / HTLC tidak diteruskan,
	/// di-fail-kan eksplisit supaya dana pengirim kembali tanpa
	/// menunggu operator atau kunci waktu 144 blok.
	///
	/// Yang TIDAK disentuh: invoice tahan hold-SCID (tidak dicatat
	/// sebagai intercept JIT), intercept yang peer-nya tidak dikenal
	/// proses ini, dan intercept selagi penerima offline (menunggu
	/// penerima kembali adalah perilaku JIT yang sah, dibantu retry
	/// pembukaan). Auto-fail tidak bisa dipicu permintaan pengirim —
	/// hanya keadaan buntu yang terverifikasi di sini.
	///
	/// Mengembalikan `(failed_payment_hashes, errors)`.
	pub(crate) fn autofail_stuck_jit_intercepts(
		&self, bound_secs: u64,
	) -> (Vec<PaymentHash>, Vec<String>) {
		let mut failed = Vec::new();
		let mut errors = Vec::new();
		if bound_secs == 0 {
			return (failed, errors);
		}
		let now = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.map(|d| d.as_secs())
			.unwrap_or(0);
		let grace_secs = jit_autofail_connected_grace_secs(bound_secs);
		let intercepts: Vec<JitIntercept> =
			self.jit_intercepts.lock().unwrap().values().cloned().collect();
		for mut it in intercepts {
			let peer_connected = it.peer.map_or(false, |p| self.peer_is_connected(&p));
			// Lacak masa online terus-menerus; putus = reset tenggang.
			let connected_since = if peer_connected {
				Some(it.peer_connected_since_unix_secs.unwrap_or(now))
			} else {
				None
			};
			if connected_since != it.peer_connected_since_unix_secs {
				it.peer_connected_since_unix_secs = connected_since;
				if let Some(entry) =
					self.jit_intercepts.lock().unwrap().get_mut(&it.intercept_id)
				{
					entry.peer_connected_since_unix_secs = connected_since;
				}
			}
			let has_usable_channel = it.peer.map_or(false, |p| {
				self.channel_manager
					.list_channels_with_counterparty(&p)
					.into_iter()
					.any(|c| c.is_usable)
			});
			let decision = jit_autofail_decision(
				it.peer.is_some(),
				now.saturating_sub(it.intercepted_at_unix_secs),
				connected_since.map(|since| now.saturating_sub(since)),
				has_usable_channel,
				bound_secs,
				grace_secs,
			);
			if decision != JitAutofailDecision::Fail {
				continue;
			}
			match self.channel_manager.fail_intercepted_htlc(it.intercept_id) {
				Ok(()) => {
					self.jit_intercepts.lock().unwrap().remove(&it.intercept_id);
					failed.push(it.payment_hash);
					log_info!(
						self.logger,
						"[jit-autofail] HTLC intercept JIT BUNTU di-fail-kan otomatis intercept_id={:?} scid={} peer={} amount_msat={} payment_hash={} umur_detik={} online_detik={} batas_detik={}",
						it.intercept_id.0,
						it.intercept_scid,
						it.peer.map(|p| p.to_string()).unwrap_or_default(),
						it.amount_msat,
						it.payment_hash,
						now.saturating_sub(it.intercepted_at_unix_secs),
						connected_since.map(|s| now.saturating_sub(s)).unwrap_or(0),
						bound_secs
					);
				},
				Err(e) => {
					if is_intercept_not_found(&e) {
						// Sudah diteruskan / selesai di level channel:
						// catatan basi dibersihkan, bukan kegagalan.
						self.jit_intercepts.lock().unwrap().remove(&it.intercept_id);
						log_info!(
							self.logger,
							"[jit-autofail] intercept {:?} sudah tidak tertahan di channel (not found); catatan dibersihkan",
							it.intercept_id.0
						);
					} else {
						let msg = format!(
							"fail_intercepted_htlc (auto-fail JIT) failed for {:?}: {:?} (tetap tertahan, dicoba lagi sapuan berikutnya)",
							it.intercept_id.0, e
						);
						log_info!(self.logger, "[jit-autofail] {}", msg);
						errors.push(msg);
					}
				},
			}
		}
		// Pangkas catatan intercept yang sudah sangat tua dan peer-nya
		// tidak dikenal / channel usable sudah ada: HTLC-nya hampir
		// pasti sudah selesai lewat jalur lain; tanpa pemangkasan
		// tabel tumbuh selamanya. Ambang longgar (24x batas) supaya
		// intercept sah yang menunggu penerima offline lama tidak
		// kehilangan catatan sebelum sempat dinilai sweeper.
		{
			let prune_age = bound_secs.saturating_mul(24);
			let mut table = self.jit_intercepts.lock().unwrap();
			table.retain(|_, it| {
				now.saturating_sub(it.intercepted_at_unix_secs) < prune_age
			});
		}
		(failed, errors)
	}

	pub(crate) async fn handle_htlc_intercepted(
		&self, intercept_scid: u64, intercept_id: InterceptId, expected_outbound_amount_msat: u64,
		payment_hash: PaymentHash,
	) {
		// Fase 1 — penahan HTLC: hold-SCID diperiksa SEBELUM layanan LSPS2.
		// Hit berarti HTLC ini ditujukan ke peer yang sudah punya channel;
		// ia harus diteruskan segera bila peer online, atau ditahan (tidak
		// dilakukan apa-apa — LDK menyimpannya di
		// `pending_intercepted_htlcs` sampai diteruskan/digagalkan) bila
		// peer offline.
		if let Some(entry) =
			self.hold_scids.read().unwrap().get(&intercept_scid).cloned()
		{
			let peer = entry.counterparty_node_id;
			let usable_channel_id = self
				.channel_manager
				.list_channels_with_counterparty(&peer)
				.into_iter()
				.find(|c| c.is_usable)
				.map(|c| c.channel_id);
			if self.peer_is_connected(&peer) {
				if let Some(channel_id) = usable_channel_id {
					match self.channel_manager.forward_intercepted_htlc(
						intercept_id,
						&channel_id,
						peer,
						expected_outbound_amount_msat,
					) {
						Ok(()) => {
							log_info!(
								self.logger,
								"[hold] HTLC FORWARDED immediately intercept_id={:?} peer={} amount_msat={}",
								intercept_id.0,
								peer,
								expected_outbound_amount_msat
							);
							return;
						},
						Err(e) => {
							log_info!(
								self.logger,
								"[hold] immediate forward failed ({:?}); holding instead",
								e
							);
						},
					}
				} else {
					log_info!(
						self.logger,
						"[hold] peer {} connected but no usable channel; holding",
						peer
					);
				}
			}
			let held_at_unix_secs = std::time::SystemTime::now()
				.duration_since(std::time::UNIX_EPOCH)
				.map(|d| d.as_secs())
				.unwrap_or(0);
			let held_at_height = self.channel_manager.current_best_block().height;
			self.held_htlcs.lock().unwrap().insert(
				intercept_id,
				HeldHtlc {
					intercept_id,
					counterparty_node_id: peer,
					channel_id: usable_channel_id,
					payment_hash,
					amount_msat: expected_outbound_amount_msat,
					held_at_unix_secs,
					held_at_height,
					cltv_delta: entry.cltv_delta,
				},
			);
			self.persist_hold_state();
			log_info!(
				self.logger,
				"[hold] HTLC HELD intercept_id={:?} peer={} amount_msat={} payment_hash={} height={} cltv_delta={}",
				intercept_id.0,
				peer,
				expected_outbound_amount_msat,
				payment_hash,
				held_at_height,
				entry.cltv_delta
			);
			return;
		}
		// Bukan hold-SCID: ini intercept JIT. Catat untuk sweeper
		// auto-fail buntu sebelum diserahkan ke layanan LSPS2.
		{
			let peer = self.jit_scid_peers.lock().unwrap().get(&intercept_scid).copied();
			let intercepted_at_unix_secs = std::time::SystemTime::now()
				.duration_since(std::time::UNIX_EPOCH)
				.map(|d| d.as_secs())
				.unwrap_or(0);
			self.jit_intercepts.lock().unwrap().insert(
				intercept_id,
				JitIntercept {
					intercept_id,
					intercept_scid,
					peer,
					payment_hash,
					amount_msat: expected_outbound_amount_msat,
					intercepted_at_unix_secs,
					peer_connected_since_unix_secs: None,
				},
			);
			log_info!(
				self.logger,
				"[jit] HTLC intercept dicatat intercept_id={:?} scid={} peer={} amount_msat={} payment_hash={}",
				intercept_id.0,
				intercept_scid,
				peer.map(|p| p.to_string()).unwrap_or_else(|| "tidak-dikenal".to_string()),
				expected_outbound_amount_msat,
				payment_hash
			);
		}
		if let Some(lsps2_service_handler) = self.liquidity_manager.lsps2_service_handler() {
			if let Err(e) = lsps2_service_handler
				.htlc_intercepted(
					intercept_scid,
					intercept_id,
					expected_outbound_amount_msat,
					payment_hash,
				)
				.await
			{
				log_error!(
					self.logger,
					"LSPS2 service failed to handle HTLCIntercepted event: {:?}",
					e
				);
			}
		}
	}

	pub(crate) async fn handle_htlc_handling_failed(&self, failure_type: HTLCHandlingFailureType) {
		if let Some(lsps2_service_handler) = self.liquidity_manager.lsps2_service_handler() {
			if let Err(e) = lsps2_service_handler.htlc_handling_failed(failure_type).await {
				log_error!(
					self.logger,
					"LSPS2 service failed to handle HTLCHandlingFailed event: {:?}",
					e
				);
			}
		}
	}

	pub(crate) async fn handle_payment_forwarded(
		&self, next_channel_id: Option<ChannelId>, skimmed_fee_msat: u64,
	) {
		if let Some(next_channel_id) = next_channel_id {
			if let Some(lsps2_service_handler) = self.liquidity_manager.lsps2_service_handler() {
				if let Err(e) =
					lsps2_service_handler.payment_forwarded(next_channel_id, skimmed_fee_msat).await
				{
					log_error!(
						self.logger,
						"LSPS2 service failed to handle PaymentForwarded: {:?}",
						e
					);
				}
			}
		}
	}
}

#[derive(Debug, Clone)]
pub(crate) struct LSPS1OpeningParamsResponse {
	supported_options: LSPS1Options,
}

/// Represents the status of an LSPS1 channel request.
#[derive(Debug, Clone)]
pub struct LSPS1OrderStatus {
	/// The id of the channel order.
	pub order_id: LSPS1OrderId,
	/// The parameters of channel order.
	pub order_params: LSPS1OrderParams,
	/// Contains details about how to pay for the order.
	pub payment_options: LSPS1PaymentInfo,
	/// Contains information about the channel state.
	pub channel_state: Option<LSPS1ChannelInfo>,
}

#[cfg(not(feature = "uniffi"))]
type LSPS1PaymentInfo = lightning_liquidity::lsps1::msgs::LSPS1PaymentInfo;

#[cfg(feature = "uniffi")]
type LSPS1PaymentInfo = crate::ffi::LSPS1PaymentInfo;

#[derive(Debug, Clone)]
pub(crate) struct LSPS2FeeResponse {
	opening_fee_params_menu: Vec<LSPS2OpeningFeeParams>,
}

#[derive(Debug, Clone)]
pub(crate) struct LSPS2BuyResponse {
	intercept_scid: u64,
	cltv_expiry_delta: u32,
}

/// A liquidity handler allowing to request channels via the [bLIP-51 / LSPS1] protocol.
///
/// Should be retrieved by calling [`Node::lsps1_liquidity`].
///
/// To open [bLIP-52 / LSPS2] JIT channels, please refer to
/// [`Bolt11Payment::receive_via_jit_channel`].
///
/// [bLIP-51 / LSPS1]: https://github.com/lightning/blips/blob/master/blip-0051.md
/// [bLIP-52 / LSPS2]: https://github.com/lightning/blips/blob/master/blip-0052.md
/// [`Node::lsps1_liquidity`]: crate::Node::lsps1_liquidity
/// [`Bolt11Payment::receive_via_jit_channel`]: crate::payment::Bolt11Payment::receive_via_jit_channel
#[derive(Clone)]
pub struct LSPS1Liquidity {
	runtime: Arc<Runtime>,
	wallet: Arc<Wallet>,
	connection_manager: Arc<ConnectionManager<Arc<Logger>>>,
	liquidity_source: Option<Arc<LiquiditySource<Arc<Logger>>>>,
	logger: Arc<Logger>,
}

impl LSPS1Liquidity {
	pub(crate) fn new(
		runtime: Arc<Runtime>, wallet: Arc<Wallet>,
		connection_manager: Arc<ConnectionManager<Arc<Logger>>>,
		liquidity_source: Option<Arc<LiquiditySource<Arc<Logger>>>>, logger: Arc<Logger>,
	) -> Self {
		Self { runtime, wallet, connection_manager, liquidity_source, logger }
	}

	/// Connects to the configured LSP and places an order for an inbound channel.
	///
	/// The channel will be opened after one of the returned payment options has successfully been
	/// paid.
	pub fn request_channel(
		&self, lsp_balance_sat: u64, client_balance_sat: u64, channel_expiry_blocks: u32,
		announce_channel: bool,
	) -> Result<LSPS1OrderStatus, Error> {
		let liquidity_source =
			self.liquidity_source.as_ref().ok_or(Error::LiquiditySourceUnavailable)?;

		let (lsp_node_id, lsp_address) =
			liquidity_source.get_lsps1_lsp_details().ok_or(Error::LiquiditySourceUnavailable)?;

		let con_node_id = lsp_node_id;
		let con_addr = lsp_address.clone();
		let con_cm = Arc::clone(&self.connection_manager);

		// We need to use our main runtime here as a local runtime might not be around to poll
		// connection futures going forward.
		self.runtime.block_on(async move {
			con_cm.connect_peer_if_necessary(con_node_id, con_addr).await
		})?;

		log_info!(self.logger, "Connected to LSP {}@{}. ", lsp_node_id, lsp_address);

		let refund_address = self.wallet.get_new_address()?;

		let liquidity_source = Arc::clone(&liquidity_source);
		let response = self.runtime.block_on(async move {
			liquidity_source
				.lsps1_request_channel(
					lsp_balance_sat,
					client_balance_sat,
					channel_expiry_blocks,
					announce_channel,
					refund_address,
				)
				.await
		})?;

		Ok(response)
	}

	/// Connects to the configured LSP and checks for the status of a previously-placed order.
	pub fn check_order_status(&self, order_id: LSPS1OrderId) -> Result<LSPS1OrderStatus, Error> {
		let liquidity_source =
			self.liquidity_source.as_ref().ok_or(Error::LiquiditySourceUnavailable)?;

		let (lsp_node_id, lsp_address) =
			liquidity_source.get_lsps1_lsp_details().ok_or(Error::LiquiditySourceUnavailable)?;

		let con_node_id = lsp_node_id;
		let con_addr = lsp_address.clone();
		let con_cm = Arc::clone(&self.connection_manager);

		// We need to use our main runtime here as a local runtime might not be around to poll
		// connection futures going forward.
		self.runtime.block_on(async move {
			con_cm.connect_peer_if_necessary(con_node_id, con_addr).await
		})?;

		let liquidity_source = Arc::clone(&liquidity_source);
		let response = self
			.runtime
			.block_on(async move { liquidity_source.lsps1_check_order_status(order_id).await })?;
		Ok(response)
	}
}

#[cfg(test)]
mod jit_autofail_tests {
	use super::*;

	#[test]
	fn buntu_penerima_online_di_fail() {
		// Umur melewati batas, peer dikenal + online terus melewati
		// tenggang, tidak ada channel usable: buntu terbukti.
		assert_eq!(
			jit_autofail_decision(true, 601, Some(121), false, 600, 120),
			JitAutofailDecision::Fail
		);
	}

	#[test]
	fn jit_sah_muda_tidak_di_fail() {
		// Channel JIT sah lahir dalam hitungan detik; intercept muda
		// tidak boleh disentuh walau peer online.
		assert_eq!(
			jit_autofail_decision(true, 30, Some(30), false, 600, 120),
			JitAutofailDecision::Wait
		);
	}

	#[test]
	fn penerima_baru_kembali_online_diberi_tenggang() {
		// Intercept tua (penerima lama offline) tapi peer baru saja
		// kembali: masa tenggang online melindungi balapan klaim.
		assert_eq!(
			jit_autofail_decision(true, 7200, Some(10), false, 600, 120),
			JitAutofailDecision::Wait
		);
	}

	#[test]
	fn penerima_offline_tidak_di_fail() {
		assert_eq!(
			jit_autofail_decision(true, 7200, None, false, 600, 120),
			JitAutofailDecision::Wait
		);
	}

	#[test]
	fn peer_tidak_dikenal_tidak_di_fail() {
		// Tanpa peer yang dikenal, "penerima online" tidak terbukti.
		assert_eq!(
			jit_autofail_decision(false, 7200, Some(7200), false, 600, 120),
			JitAutofailDecision::Wait
		);
	}

	#[test]
	fn channel_usable_tidak_di_fail() {
		assert_eq!(
			jit_autofail_decision(true, 7200, Some(7200), true, 600, 120),
			JitAutofailDecision::Wait
		);
	}

	#[test]
	fn batas_nol_mematikan_aturan() {
		assert_eq!(
			jit_autofail_decision(true, 7200, Some(7200), false, 0, 120),
			JitAutofailDecision::Wait
		);
	}

	#[test]
	fn tenggang_online_seperlima_batas_dijepit() {
		assert_eq!(jit_autofail_connected_grace_secs(600), 120);
		assert_eq!(jit_autofail_connected_grace_secs(100), 20);
		assert_eq!(jit_autofail_connected_grace_secs(10), 5);
		assert_eq!(jit_autofail_connected_grace_secs(3600), 120);
	}
}
