//! Server LSP Nusacoin — layani JIT channel via LSPS2 (bLIP-52).
//!
//! Konfigurasi via environment variable:
//!   LSP_NETWORK    - "testnet" (default) atau "mainnet"
//!   LSP_STOP_FILE  - path file sinyal stop graceful (default "/tmp/stop-lsp";
//!                    wajib beda per instance bila dua server jalan di satu mesin)
//!   LSP_ELECTRUM   - alamat electrum, mis. "163.245.193.102:60009"
//!   LSP_LISTEN     - alamat listen P2P, mis. "0.0.0.0:9738"
//!   LSP_ANNOUNCE_ADDR - alamat yang DIUMUMKAN ke jaringan gossip
//!                    (opsional, mis. "203.0.113.10:9739"); inilah alamat
//!                    yang dipakai node lain untuk menghubungi kita.
//!                    Berbeda dari LSP_LISTEN (alamat bind lokal). Bila
//!                    tidak diisi, alamat listen yang diumumkan
//!                    (perilaku lama).
//!   LSP_STORAGE    - direktori data, mis. "/tmp/lsp-server-testnet"
//!   LSP_TOKEN      - token akses wajib dari client (require_token)
//!   LSP_PAY_FILE   - path file pemicu bayar langsung: operator menulis
//!                    invoice (satu baris) ke file ini, server membayarnya
//!                    tepat satu kali lalu mengosongkan file. Untuk kirim
//!                    langsung LSP -> HP tanpa perantara sender.
//!   LSP_PAY_MAX_NUSAN - PENGAMAN WAJIB mode bayar: batas maksimum nominal
//!                    per pembayaran, dalam nusan. Bila LSP_PAY_FILE terisi
//!                    tapi env ini kosong/tidak valid, mode bayar NONAKTIF
//!                    total (server tetap jalan, tidak membayar apa pun).
//!                    Invoice tanpa nominal atau di atas batas ditolak.
//!   LSP_PAY_ONLY_NODE - PENGAMAN opsional: node_id hex (66 karakter) satu-
//!                    satunya tujuan yang boleh dibayar. Bila terisi tapi
//!                    tidak valid, mode bayar juga NONAKTIF total.
//!   LSP_JIT_WATCHDOG_SECS - WATCHDOG JIT: ambang detik sejak sebuah channel
//!                    mencapai ChannelReady tanpa PaymentForwarded sebelum
//!                    alarm "[lsp] WATCHDOG:" dicetak (berulang tiap ambang
//!                    selama pembayaran belum terforward). Default 120;
//!                    0 = nonaktif; nilai tidak valid = peringatan + default.
//!                    Catatan: entri juga dibuat untuk channel yang dibuka
//!                    manual (LSP_PEER_OPEN) — entri terhapus pada forward
//!                    pertama atau saat channel tutup; alarm bersifat advis.
//!   LSP_PROMISE_SECRET - hex 32 byte untuk promise_secret LSPS2
//!   LSP_ALIAS      - alias node (opsional, default "NUX-LSP-testnet")
//!   LSP_CTRL_LISTEN - alamat bind API kendali HTTP mesin sewa channel
//!                    (bawaan "127.0.0.1:19738"). HANYA alamat loopback
//!                    (127.0.0.1 / [::1]) diterima; alamat lain ditolak
//!                    dan API nonaktif.
//!   LSP_CTRL_TOKEN - token akses API kendali (header X-LSP-CTRL-TOKEN).
//!                    TANPA env ini, API kendali NONAKTIF total (tidak
//!                    ada thread, tidak ada port — perilaku lama tidak
//!                    berubah). Lihat "API kendali" di akhir file.
//!   LSP_REFUND_MAX_NUSAN - PENGAMAN WAJIB endpoint refund on-chain:
//!                    batas maksimum nominal per refund, dalam nusan.
//!                    Bila kosong/tidak valid/nol, endpoint refund
//!                    NONAKTIF total (403) — token kendali yang bocor
//!                    tidak boleh bisa menguras float. Lihat
//!                    POST /refund-onchain di "API kendali".
//!
//! Dijalankan: cargo run --example lsp_server
use ldk_node::bitcoin::Network;
use ldk_node::lightning::ln::msgs::SocketAddress;
use ldk_node::liquidity::LSPS2ServiceConfig;
use ldk_node::Builder;
use std::collections::HashMap;
use std::str::FromStr;
use std::time::{Duration, Instant};

fn env(name: &str, default: &str) -> String {
	std::env::var(name).unwrap_or_else(|_| default.to_string())
}

/// Plafon pembayaran JIT (LSPS2 `max_payment_size_msat`): 10.000 NUX —
/// rescale plafon JIT ke ekonomi NUX, keputusan NUX 11 Des 2026 (literal
/// lama 0,05 NUX kebawa skala BTC). Konstanta bersama supaya endpoint
/// `POST /check-receive` menjawab dengan plafon yang sama persis dengan
/// yang ditegakkan LSPS2.
const LSP_JIT_MAX_PAYMENT_MSAT: u64 = 1_000_000_000_000_000;
/// Minimum pembayaran JIT (LSPS2 `min_payment_size_msat`): 1.000 nusan.
const LSP_JIT_MIN_PAYMENT_MSAT: u64 = 1_000_000;

/// Fase 1 — pastikan tiap peer yang terkoneksi dan punya channel usable
/// punya hold-SCID (idempotent; mengembalikan jumlah peer yang dipastikan).
/// Dipanggil sekali saat start dan berkala di loop: `ChannelReady` TIDAK
/// terpicu saat peer reconnect ke channel yang sudah ready (terbukti di lab
/// regtest Fase 1 — `/hold-scids` tetap kosong sesudah R reconnect), jadi
/// hanya mengandalkan event itu membuat peer lama tidak pernah dapat
/// hold-SCID. Gagal per peer hanya di-log (peer lain tetap diproses).
fn ensure_hold_scids_for_connected_peers(node: &std::sync::Arc<ldk_node::Node>) -> usize {
	let mut ensured = 0;
	let peers: Vec<_> = node
		.list_peers()
		.into_iter()
		.filter(|p| p.is_connected)
		.map(|p| p.node_id)
		.collect();
	for peer in peers {
		let usable = node
			.list_channels()
			.iter()
			.any(|c| c.counterparty_node_id == peer && c.is_usable);
		if !usable {
			continue;
		}
		match node.ensure_hold_scid(peer) {
			Ok(_) => ensured += 1,
			Err(e) => println!(
				"[lsp] [hold] ensure_hold_scid gagal untuk {}: {:?}",
				peer, e
			),
		}
	}
	ensured
}

/// Fase 1 — tulis log node (termasuk `[hold]` dari crate) ke stdout
/// (server.log). Tanpa ini, `log_info!`/`log_error!` dari crate hilang:
/// builder bawaan tidak memasang logger apa pun, jadi peristiwa penahan
/// (HTLC HELD / dilepas / digagalkan / dipulihkan) tidak terlihat di log
/// operator. Hanya Info ke atas — Debug/Trace/Gossip terlalu berisik.
struct StdoutLogWriter;

impl ldk_node::logger::LogWriter for StdoutLogWriter {
	fn log<'a>(&self, record: ldk_node::logger::LogRecord<'a>) {
		match record.level {
			ldk_node::logger::LogLevel::Info
			| ldk_node::logger::LogLevel::Warn
			| ldk_node::logger::LogLevel::Error => {
				println!("[ldk {:?}] {}", record.level, record.args);
			},
			_ => {},
		}
	}
}

fn main() {
	let network_name = env("LSP_NETWORK", "testnet");
	let is_mainnet = network_name == "mainnet";
	let network = if is_mainnet { Network::Nusacoin } else { Network::NusacoinTestnet };
	let electrum = env("LSP_ELECTRUM", "163.245.193.102:60009");
	let listen = env("LSP_LISTEN", "0.0.0.0:9738");
	let storage = env("LSP_STORAGE", "/tmp/lsp-server-testnet");
	let seed_path = std::env::var("LSP_SEED_PATH").ok();
	let token = env("LSP_TOKEN", "nux-lsp-test-token");
	let alias = env("LSP_ALIAS", if is_mainnet { "NUX-LSP-mainnet" } else { "NUX-LSP-testnet" });
	let promise_hex =
		env("LSP_PROMISE_SECRET", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
	let mut promise_secret = [0u8; 32];
	for (i, chunk) in promise_hex.as_bytes().chunks(2).enumerate().take(32) {
		let s = std::str::from_utf8(chunk).unwrap();
		promise_secret[i] = u8::from_str_radix(s, 16).unwrap();
	}

	println!("[lsp] network={} electrum={} listen={} storage={}", network_name, electrum, listen, storage);

	let service_config = LSPS2ServiceConfig {
		require_token: Some(token),
		advertise_service: true,
		channel_opening_fee_ppm: 5_000, // 0.5% — keputusan NUX 18 Okt 2026
		channel_over_provisioning_ppm: 100_000, // 10%
		min_channel_opening_fee_msat: 1_000, // 1 nusan — keputusan NUX
		min_channel_lifetime: 36, // ~54 jam @ 90 mnt/block
		max_client_to_self_delay: 2016,
		min_payment_size_msat: LSP_JIT_MIN_PAYMENT_MSAT,
		max_payment_size_msat: LSP_JIT_MAX_PAYMENT_MSAT,
		min_jit_channel_size_msat: 25_000_000, // 25.000 nusan — keputusan NUX 30 Okt 2026 (tahap awal)
		client_trusts_lsp: true,
	};

	let mut builder = Builder::new();
	builder.set_network(network);
	// Fase 1 — lab regtest: bila LSP_BITCOIND_RPC diisi (mis. "127.0.0.1:18443"),
	// pakai chain source bitcoind RPC — regtest tidak punya electrs (fork
	// electrs tidak mengenal network nusacoin-regtest; magic blk regtest
	// fabfb5da ≠ magic testnet 0b110907). Bila tidak diisi, perilaku lama
	// (electrum) tidak berubah.
	if let Ok(bitcoind) = std::env::var("LSP_BITCOIND_RPC") {
		let (rpc_host, rpc_port) = bitcoind
			.rsplit_once(':')
			.expect("LSP_BITCOIND_RPC harus host:port");
		let rpc_port: u16 = rpc_port.parse().expect("LSP_BITCOIND_RPC: port tidak valid");
		let rpc_user = env("LSP_BITCOIND_USER", "labuser");
		let rpc_password = env("LSP_BITCOIND_PASS", "labpass-regtest-only");
		println!("[lsp] chain source: bitcoind RPC {}:{}", rpc_host, rpc_port);
		builder.set_chain_source_bitcoind_rpc(
			rpc_host.to_string(),
			rpc_port,
			rpc_user,
			rpc_password,
		);
	} else {
		builder.set_chain_source_electrum(electrum, None);
	}
	builder.set_storage_dir_path(storage.clone());
	if let Some(sp) = seed_path {
		println!("[lsp] memakai seed file: {}", sp);
		builder.set_entropy_seed_path(sp);
	}
	builder
		.set_listening_addresses(vec![SocketAddress::from_str(&listen).expect("listen addr")])
		.expect("set_listening_addresses");
	builder.set_node_alias(alias).expect("set_node_alias");
	// Alamat pengumuman gossip terpisah dari alamat bind: LSP_ANNOUNCE_ADDR
	// (mis. IP publik VPS) diumumkan ke jaringan, sementara LSP_LISTEN tetap
	// alamat bind lokal (0.0.0.0). Tanpa env ini, alamat listen yang
	// diumumkan (perilaku bawaan ldk-node, tidak berubah).
	if let Ok(announce) = std::env::var("LSP_ANNOUNCE_ADDR") {
		let announce = announce.trim();
		if !announce.is_empty() {
			let addr =
				SocketAddress::from_str(announce).expect("LSP_ANNOUNCE_ADDR tidak valid");
			builder
				.set_announcement_addresses(vec![addr])
				.expect("set_announcement_addresses");
			println!("[lsp] alamat pengumuman (gossip): {}", announce);
		}
	}
	// Batas ukuran channel MASUK (channel self-funded pengguna ke LSP):
	// bawaan rust-lightning adalah batas pra-wumbo 2^24-1 = 16.777.215
	// nusan (±0,168 NUX) — pada uji testnet 10 Nov 2026 channel 0,2 NUX
	// ditolak LSP di tahap penerimaan ("funding must be at most
	// 16777215"). Wumbo sudah teriklan aktif di kedua sisi, jadi batas
	// penerimaan ini satu-satunya penghalang. Bawaan server: TANPA
	// plafon (u64::MAX). Operator bisa memasang plafon lewat
	// LSP_MAX_FUNDING_NUSAN=<nusan>.
	let max_funding_nusan: u64 = match std::env::var("LSP_MAX_FUNDING_NUSAN") {
		Ok(v) => v
			.trim()
			.parse()
			.expect("LSP_MAX_FUNDING_NUSAN tidak valid (harus angka nusan)"),
		Err(_) => u64::MAX,
	};
	builder.set_max_funding_satoshis(max_funding_nusan);
	println!("[lsp] batas funding channel masuk: {} nusan", max_funding_nusan);
	builder.set_liquidity_provider_lsps2(service_config);
	// Fase 1 — log crate (termasuk [hold]) ke stdout / server.log.
	builder.set_custom_logger(std::sync::Arc::new(StdoutLogWriter));

	let node = std::sync::Arc::new(builder.build().expect("[lsp] build gagal"));
	let fund_addr = node.onchain_payment().new_address().expect("[lsp] new_address gagal");
	println!("[lsp] FUNDING_ADDRESS: {}", fund_addr);
	// node_id dicetak SEBELUM start: start() bisa gagal bila electrum belum
	// terjangkau (mis. electrs masih sync), tapi identitas node sudah final
	// sejak build() dan dibutuhkan untuk konfigurasi client.
	println!("[lsp] node_id={}", node.node_id());
	node.start().expect("[lsp] start gagal");
	println!("[lsp] melayani LSPS2, Ctrl+C untuk berhenti");
	// Fase 1 — sapuan awal hold-SCID (biasanya 0 peer saat start; sapuan
	// berkala di loop yang menangkap peer yang terkoneksi belakangan).
	let ensured = ensure_hold_scids_for_connected_peers(&node);
	if ensured > 0 {
		println!("[lsp] [hold] hold-SCID dipastikan untuk {} peer (start)", ensured);
	}

	// Registry channel yatim (deteksi pemulihan saldo ELNUX): snapshot
	// persisten semua channel di direktori storage, supaya channel yang
	// sudah tertutup paksa tetap bisa dilaporkan ke pemiliknya lewat
	// GET /channel-yatim/{node_id} walau sudah hilang dari list_channels
	// dan walau server restart. Lihat bagian "Registry channel yatim".
	let yatim_registry = std::sync::Arc::new(std::sync::Mutex::new(YatimRegistry::load(
		std::path::Path::new(&storage).join("channel_yatim.json"),
	)));
	{
		let mut reg = yatim_registry.lock().unwrap();
		reg.snapshot_channels(&node.list_channels());
		println!(
			"[lsp] registry channel yatim: {} entri dimuat/diperbarui",
			reg.entries.len()
		);
	}

	// API kendali HTTP minimal untuk mesin sewa channel (lihat akhir file).
	// Aktif hanya bila LSP_CTRL_TOKEN diisi; tanpa token, tidak ada thread
	// dan tidak ada port — perilaku lama tidak berubah.
	match std::env::var("LSP_CTRL_TOKEN") {
		Ok(t) if !t.trim().is_empty() => {
			let token = t.trim().to_string();
			let listen = env("LSP_CTRL_LISTEN", "127.0.0.1:19738");
			match ctrl_listen_addr(&listen) {
				Some(addr) => {
					let ctrl_node = std::sync::Arc::clone(&node);
					let refund_max = refund_parse_max(
						std::env::var("LSP_REFUND_MAX_NUSAN").ok().as_deref(),
					);
					match refund_max {
						Some(m) => println!(
							"[lsp] endpoint refund on-chain AKTIF, batas maksimum {} nusan per refund",
							m
						),
						None => println!(
							"[lsp] endpoint refund on-chain NONAKTIF (LSP_REFUND_MAX_NUSAN tidak diisi/tidak valid)"
						),
					}
					let ctrl_state = std::sync::Arc::new(CtrlState {
						registry: std::sync::Arc::clone(&yatim_registry),
						refund: std::sync::Arc::new(std::sync::Mutex::new(RefundRegistry::load(
							std::path::Path::new(&storage).join("refund_onchain.json"),
						))),
						refund_max_nusan: refund_max,
						network,
					});
					std::thread::spawn(move || {
						ctrl_serve(ctrl_node, addr, token, ctrl_state)
					});
					println!("[lsp] API kendali aktif di {}", listen);
				},
				None => println!(
					"[lsp] PERINGATAN: API kendali NONAKTIF — LSP_CTRL_LISTEN={:?} bukan alamat loopback (hanya 127.0.0.1 / [::1] diizinkan)",
					listen
				),
			}
		},
		_ => println!("[lsp] API kendali NONAKTIF (LSP_CTRL_TOKEN tidak diisi)"),
	}

	// Uji: buka channel ke peer jika diminta via LSP_PEER_OPEN=node_id@host:port:sats:push_msat
	// LSP_PEER_OPEN_ANNOUNCED=1 -> channel ANNOUNCED (publik, masuk graf) via
	// Node::open_announced_channel; tanpa flag ini perilaku lama dipertahankan:
	// channel PRIVAT via Node::open_channel. Flag ini HANYA memengaruhi
	// pembukaan manual ini — channel JIT (LSPS2, inbound) dan channel lain
	// yang sudah ada tidak disentuh.
	// Tunggu wallet sync dulu (maks 5 menit) agar dana terlihat.
	if let Ok(spec) = std::env::var("LSP_PEER_OPEN") {
		println!("[lsp] menunggu wallet sync sebelum buka channel...");
		let mut synced_balance = 0u64;
		for _ in 0..60 {
			std::thread::sleep(Duration::from_secs(5));
			let bal = node.list_balances();
			if bal.total_onchain_balance_sats > 0 {
				synced_balance = bal.total_onchain_balance_sats;
				break;
			}
		}
		println!("[lsp] saldo on-chain: {} sats", synced_balance);
		let parts: Vec<&str> = spec.split('@').collect();
		let peer_id =
			ldk_node::bitcoin::secp256k1::PublicKey::from_str(parts[0]).expect("peer node_id");
		let ap: Vec<&str> = parts[1].split(':').collect();
		let addr = SocketAddress::from_str(&format!("{}:{}", ap[0], ap[1])).expect("peer addr");
		let sats: u64 = ap[2].parse().expect("sats");
		let push_msat: u64 = ap[3].parse().expect("push_msat");
		let announced = std::env::var("LSP_PEER_OPEN_ANNOUNCED")
			.map(|v| v.trim() == "1")
			.unwrap_or(false);
		println!(
			"[lsp] membuka channel {} ke {} ({} sats, push {} msat)...",
			if announced { "ANNOUNCED" } else { "privat" },
			peer_id,
			sats,
			push_msat
		);
		let res = if announced {
			node.open_announced_channel(peer_id, addr, sats, Some(push_msat), None)
		} else {
			node.open_channel(peer_id, addr, sats, Some(push_msat), None)
		};
		match res {
			Ok(id) => println!("[lsp] channel open diminta, id={:?}", id),
			Err(e) => println!("[lsp] GAGAL open channel: {:?}", e),
		}
	}

	// Mode bayar langsung: file pemicu (operator menulis invoice ke file).
	// Pengaman: tanpa LSP_PAY_MAX_NUSAN yang valid mode bayar NONAKTIF
	// total — tidak ada keadaan "mode bayar hidup tanpa pagar".
	let pay_file = std::env::var("LSP_PAY_FILE").ok();
	let pay_max_nusan: Option<u64> = std::env::var("LSP_PAY_MAX_NUSAN")
		.ok()
		.and_then(|v| v.trim().parse::<u64>().ok())
		.filter(|v| *v > 0);
	let pay_only_node_raw = std::env::var("LSP_PAY_ONLY_NODE").ok();
	let pay_only_node: Option<String> = pay_only_node_raw
		.as_ref()
		.map(|v| v.trim().to_lowercase())
		.filter(|v| v.len() == 66 && v.chars().all(|c| c.is_ascii_hexdigit()));
	let pay_config_valid = pay_max_nusan.is_some()
		&& (pay_only_node_raw.is_none() || pay_only_node.is_some());
	let pay_active = pay_file.is_some() && pay_config_valid;
	if let Some(pf) = &pay_file {
		if pay_active {
			println!(
				"[lsp] mode bayar langsung AKTIF: tulis invoice ke {} (pengaman: batas {} nusan/pembayaran{})",
				pf,
				pay_max_nusan.unwrap(),
				match &pay_only_node {
					Some(n) => format!(", hanya ke node {}", n),
					None => ", tanpa pembatasan tujuan".to_string(),
				}
			);
		} else {
			println!(
				"[lsp] PERINGATAN: mode bayar NONAKTIF — LSP_PAY_MAX_NUSAN wajib diisi (dan LSP_PAY_ONLY_NODE harus hex 66 karakter bila diisi). Server tetap jalan tapi TIDAK akan membayar invoice apa pun."
			);
		}
	}

	// Watchdog JIT: lacak channel yang mencapai ChannelReady tapi belum
	// meneruskan pembayaran (PaymentForwarded). Insiden produksi 29 Okt
	// 2026: penerima terputus tepat di jendela penerusan, pembayaran
	// menggantung diam di state PendingPayment LSPS2 (layanan tidak punya
	// pengulang/pengingat; HTLC baru gagal otomatis dekat kadaluwarsa
	// CLTV). Fail-fast dari kode example TIDAK mungkin: ldk-node tidak
	// mengekspos LiquidityManager ke pemakai Node, dan satu-satunya API
	// fail-backwards LSPS2ServiceHandler (channel_open_failed) hanya sah
	// pada state PendingChannelOpen (sebelum ChannelReady). Maka watchdog
	// di sini = deteksi + alarm berkala agar operator segera bertindak.
	let watchdog_secs: u64 = match std::env::var("LSP_JIT_WATCHDOG_SECS") {
		Ok(v) => match v.trim().parse::<u64>() {
			Ok(n) => n,
			Err(_) => {
				println!(
					"[lsp] PERINGATAN: LSP_JIT_WATCHDOG_SECS={:?} tidak valid, memakai default 120 detik",
					v
				);
				120
			},
		},
		Err(_) => 120,
	};
	let watchdog_on = watchdog_secs > 0;
	if watchdog_on {
		println!(
			"[lsp] watchdog JIT AKTIF: alarm bila channel siap > {} detik tanpa PaymentForwarded",
			watchdog_secs
		);
	} else {
		println!("[lsp] watchdog JIT nonaktif (LSP_JIT_WATCHDOG_SECS=0)");
	}
	// Kunci: channel_id (format Debug, konsisten antar-variant event).
	// Nilai: (waktu ChannelReady, counterparty, waktu alarm terakhir).
	let mut jit_watch: HashMap<String, (Instant, String, Option<Instant>)> = HashMap::new();

	// Auto-fail intercept JIT buntu: HTLC intercept JIT yang
	// penerima-nya online terus melewati masa tenggang tetapi
	// channel JIT tidak kunjung lahir / HTLC tidak diteruskan
	// melewati batas ini di-fail-kan otomatis (dana pengirim
	// kembali tanpa operator, tanpa menunggu kunci waktu 144
	// blok). Invoice tahan penerima offline tidak disentuh.
	// Default konservatif 600 detik: channel JIT sah lahir dalam
	// hitungan detik dan retry pembukaan berjalan tiap putaran,
	// jadi 10 menit jauh di atas kebutuhan sah mana pun.
	// LSP_JIT_AUTOFAIL_SECS=0 mematikan aturan ini.
	let jit_autofail_secs: u64 = match std::env::var("LSP_JIT_AUTOFAIL_SECS") {
		Ok(v) => match v.trim().parse::<u64>() {
			Ok(n) => n,
			Err(_) => {
				println!(
					"[lsp] PERINGATAN: LSP_JIT_AUTOFAIL_SECS={:?} tidak valid, memakai default 600 detik",
					v
				);
				600
			},
		},
		Err(_) => 600,
	};
	if jit_autofail_secs > 0 {
		println!(
			"[lsp] auto-fail intercept JIT buntu AKTIF: batas {} detik (penerima online terus + channel tidak lahir)",
			jit_autofail_secs
		);
	} else {
		println!("[lsp] auto-fail intercept JIT buntu NONAKTIF (LSP_JIT_AUTOFAIL_SECS=0)");
	}

	// Event loop: laporkan event penting, jalan sampai ada file stop
	// (graceful shutdown agar wallet tidak korup — JANGAN kill -9)
	let stop_file = env("LSP_STOP_FILE", "/tmp/stop-lsp");
	println!("[lsp] graceful stop: sentuh {}", stop_file);
	let _ = std::fs::remove_file(&stop_file);
	// Diagnostik rig: cetak saldo channel berkala bila LSP_DUMP_CHANNELS diisi.
	let dump_channels = std::env::var("LSP_DUMP_CHANNELS").is_ok();
	let mut tick: u64 = 0;
	// Fase 1 — penahan HTLC: throttle percobaan auto-release per peer
	// (hex -> Instant) + jadwal sweeper fail eksplisit.
	let mut release_attempts: HashMap<String, Instant> = HashMap::new();
	let mut last_hold_sweep = Instant::now();
	let mut last_hold_ensure = Instant::now();
	let mut yatim_last_snapshot = Instant::now();
	loop {
		tick += 1;
		// Snapshot registry channel yatim berkala (saldo klien berubah
		// tiap pembayaran; snapshot event di bawah menutup celah di
		// antara, berkala ini jaring pengamannya).
		if yatim_last_snapshot.elapsed() >= Duration::from_secs(2) {
			yatim_last_snapshot = Instant::now();
			yatim_registry
				.lock()
				.unwrap()
				.snapshot_channels(&node.list_channels());
		}
		if dump_channels && tick % 100 == 1 {
			for ch in node.list_channels() {
				println!(
					"[lsp] channels[berkala]: id={:?} value={} nusan usable={} outbound={} msat inbound={} msat",
					ch.channel_id, ch.channel_value_sats, ch.is_usable,
					ch.outbound_capacity_msat, ch.inbound_capacity_msat
				);
			}
		}
		if std::path::Path::new(&stop_file).exists() {
			println!("[lsp] stop signal diterima, shutdown graceful...");
			break;
		}
		// Pemicu bayar langsung: ada invoice baru di file pemicu?
		if let Some(pf) = &pay_file {
			if let Ok(content) = std::fs::read_to_string(pf) {
				let invoice_str = content.trim().to_string();
				if !invoice_str.is_empty() {
					// Kosongkan dulu: satu invoice dibayar tepat satu kali,
					// walau proses bayarnya sendiri ternyata gagal.
					let _ = std::fs::write(pf, "");
					match invoice_str
						.parse::<ldk_node::lightning_invoice::Bolt11Invoice>()
					{
						Ok(invoice) => {
							// Pengaman SEBELUM membayar: mode nonaktif,
							// invoice tanpa nominal, nominal di atas batas,
							// atau tujuan di luar whitelist selalu ditolak.
							let amount_nusan = invoice
								.amount_milli_satoshis()
								.map(|m| m / 1000);
							let mut tolak: Option<String> = None;
							if !pay_active {
								tolak = Some(
									"mode bayar nonaktif (konfigurasi pengaman tidak lengkap)"
										.to_string(),
								);
							} else if amount_nusan.is_none() {
								tolak = Some("invoice tanpa nominal".to_string());
							} else if amount_nusan.unwrap()
								> pay_max_nusan.unwrap()
							{
								tolak = Some(format!(
									"nominal {} nusan melebihi batas LSP_PAY_MAX_NUSAN {} nusan",
									amount_nusan.unwrap(),
									pay_max_nusan.unwrap()
								));
							} else if let Some(only) = &pay_only_node {
								let payee =
									invoice.recover_payee_pub_key().to_string();
								if payee != *only {
									tolak = Some(format!(
										"tujuan {} di luar LSP_PAY_ONLY_NODE {}",
										payee, only
									));
								}
							}
							match tolak {
								Some(alasan) => println!(
									"[lsp] pembayaran DITOLAK (pengaman): {}",
									alasan
								),
								None => {
									println!(
										"[lsp] membayar invoice langsung ({} nusan)...",
										amount_nusan.unwrap_or(0)
									);
									match node.bolt11_payment().send(&invoice, None) {
										Ok(pid) => println!(
											"[lsp] pembayaran langsung terkirim, id={:?}",
											pid
										),
										Err(e) => println!(
											"[lsp] pembayaran langsung GAGAL: {:?}",
											e
										),
									}
								}
							}
						}
						Err(e) => println!(
							"[lsp] invoice di file bayar tidak valid: {:?}",
							e
						),
					}
				}
			}
		}
		// Watchdog JIT: bunyikan alarm untuk channel yang sudah Ready
		// melewati ambang tanpa PaymentForwarded (berulang tiap ambang).
		if watchdog_on {
			let now = Instant::now();
			for (ch_id, (ready_at, peer, last_alarm)) in jit_watch.iter_mut() {
				let stuck_secs = now.duration_since(*ready_at).as_secs();
				if stuck_secs < watchdog_secs {
					continue;
				}
				let due = match last_alarm {
					None => true,
					Some(t) => now.duration_since(*t).as_secs() >= watchdog_secs,
				};
				if due {
					println!(
						"[lsp] WATCHDOG: channel {} (peer {}) sudah {} detik sejak ChannelReady TANPA PaymentForwarded — pembayaran JIT diduga tertahan (penerima mungkin terputus di jendela penerusan); dana pengirim belum sampai — TIDAK ada fail-back otomatis untuk HTLC intercept: dana hanya kembali bila HTLC di-fail-kan eksplisit (endpoint /fail-held-htlc / sweeper) atau pengirim menggagalkannya sendiri",
						ch_id, peer, stuck_secs
					);
					*last_alarm = Some(now);
				}
			}
		}
		// Retry pembukaan channel JIT yang gagal sesaat saat HTLC
		// di-intercept (penerima belum terhubung di momen itu):
		// begitu peer-nya kembali, channel dibuka dan HTLC yang
		// tertahan diteruskan — bukan menggantung sampai CLTV habis.
		match node.retry_pending_jit_opens() {
			Ok(n) if n > 0 => {
				println!("[lsp] [jit] {} channel JIT tertunda dibuka pada retry", n)
			},
			Ok(_) => {},
			Err(e) => println!("[lsp] [jit] retry channel JIT gagal: {:?}", e),
		}
		// Auto-fail intercept JIT buntu (sesudah retry pembukaan di
		// atas, supaya channel yang baru lahir pada putaran ini
		// sempat meneruskan HTLC-nya lebih dulu).
		if jit_autofail_secs > 0 {
			match node.autofail_stuck_jit_intercepts(jit_autofail_secs) {
				Ok((n, errs)) => {
					if n > 0 {
						println!(
							"[lsp] [jit-autofail] {} HTLC intercept JIT buntu di-fail-kan otomatis (dana kembali ke pengirim)",
							n
						);
					}
					for e in errs {
						println!("[lsp] [jit-autofail] {}", e);
					}
				},
				Err(e) => println!("[lsp] [jit-autofail] sapuan gagal: {:?}", e),
			}
		}
		// Fase 1 — penahan HTLC, auto-release: bila ada HTLC tertahan dan
		// peer-nya sudah kembali online (dan channel-nya usable), teruskan
		// sekarang. Percobaan gagal di-throttle 5 detik per peer agar tidak
		// spam. (Polling karena tidak ada event peer-connected publik —
		// lihat laporan spike.)
		if let Ok(held) = node.list_held_htlcs() {
			if !held.is_empty() {
				let mut peers: Vec<String> = held
					.iter()
					.map(|h| h.counterparty_node_id.to_string())
					.collect();
				peers.sort();
				peers.dedup();
				for peer_hex in peers {
					let online = node.list_peers().iter().any(|p| {
						p.node_id.to_string() == peer_hex && p.is_connected
					});
					if !online {
						continue;
					}
					let throttled = release_attempts.get(&peer_hex).map(|t| {
						t.elapsed() < Duration::from_secs(5)
					});
					if throttled.unwrap_or(false) {
						continue;
					}
					release_attempts.insert(peer_hex.clone(), Instant::now());
					let peer_id = match ldk_node::bitcoin::secp256k1::PublicKey::from_str(
						&peer_hex,
					) {
						Ok(pk) => pk,
						Err(_) => continue,
					};
					match node.release_held_htlcs_for_peer(peer_id) {
						Ok((n, errs)) => {
							if n > 0 {
								println!(
									"[lsp] [hold] auto-release: {} HTLC diteruskan ke {}",
									n, peer_hex
								);
							}
							for e in errs {
								println!("[lsp] [hold] auto-release: {}", e);
							}
						},
						Err(e) => println!(
							"[lsp] [hold] auto-release gagal untuk {}: {:?}",
							peer_hex, e
						),
					}
				}
			}
		}
		// Fase 1 — sapuan hold-SCID berkala (tiap 60 detik): peer yang
		// reconnect ke channel yang sudah ready tidak memicu ChannelReady.
		if last_hold_ensure.elapsed() >= Duration::from_secs(60) {
			last_hold_ensure = Instant::now();
			let _ = ensure_hold_scids_for_connected_peers(&node);
		}
		// Fase 1 — penahan HTLC, sweeper fail eksplisit (tiap 30 detik):
		// HTLC tertahan yang anggaran CLTV-nya habis digagalkan via
		// `fail_intercepted_htlc` — satu-satunya jalan fail-back yang
		// terbukti ada (tidak ada fail-back otomatis untuk HTLC intercept).
		if last_hold_sweep.elapsed() >= Duration::from_secs(30) {
			last_hold_sweep = Instant::now();
			let height = node.status().current_best_block.height;
			match node.fail_overdue_held_htlcs(height) {
				Ok((failed, dropped, errs)) => {
					if failed > 0 {
						println!(
							"[lsp] [hold] sweeper: {} HTLC digagalkan (anggaran CLTV habis, tinggi {})",
							failed, height
						);
					}
					if dropped > 0 {
						println!(
							"[lsp] [hold] sweeper: {} catatan basi dibersihkan",
							dropped
						);
					}
					for e in errs {
						println!("[lsp] [hold] sweeper: {}", e);
					}
				},
				Err(e) => println!("[lsp] [hold] sweeper gagal: {:?}", e),
			}
		}
		// wait_next_event dengan timeout via polling
		let mut got_event = false;
		for _ in 0..20 {
			if let Some(event) = node.next_event() {
				// Registry channel yatim: channel tertutup ditandai dari
				// event (satu-satunya sumber kebenaran penutupan; channel
				// yang hilang dari list_channels tanpa event TIDAK
				// ditandai otomatis supaya tidak ada balapan snapshot).
				match &event {
					ldk_node::Event::ChannelClosed {
						channel_id,
						user_channel_id,
						counterparty_node_id,
						..
					} => {
						yatim_registry.lock().unwrap().mark_closed(
							&user_channel_id.0.to_string(),
							&ctrl_hex(&channel_id.0),
							counterparty_node_id.map(|p| p.to_string()).as_deref(),
						);
					},
					ldk_node::Event::ChannelReady { .. }
					| ldk_node::Event::PaymentReceived { .. }
					| ldk_node::Event::PaymentSuccessful { .. }
					| ldk_node::Event::PaymentForwarded { .. } => {
						yatim_registry
							.lock()
							.unwrap()
							.snapshot_channels(&node.list_channels());
					},
					_ => {},
				}
				if watchdog_on {
					match &event {
						ldk_node::Event::ChannelReady {
							channel_id,
							counterparty_node_id,
							..
						} => {
							jit_watch.insert(
								format!("{:?}", channel_id),
								(
									Instant::now(),
									counterparty_node_id
										.map(|p| p.to_string())
										.unwrap_or_else(|| "-".to_string()),
									None,
								),
							);
						},
						ldk_node::Event::PaymentForwarded {
							next_channel_id, ..
						} => {
							jit_watch.remove(&format!("{:?}", next_channel_id));
						},
						ldk_node::Event::ChannelClosed { channel_id, .. } => {
							jit_watch.remove(&format!("{:?}", channel_id));
						},
						_ => {},
					}
				}
				// Fase 1 — penahan HTLC: tiap channel yang menjadi Ready
				// memastikan peer-nya punya hold-SCID (idempotent), dan
				// channel yang tertutup membuang catatan HTLC tertahan peer
				// itu (tidak lagi bisa diteruskan).
				match &event {
					ldk_node::Event::ChannelReady { counterparty_node_id: Some(peer), .. } => {
						match node.ensure_hold_scid(*peer) {
							Ok(scid) => println!(
								"[lsp] [hold] hold-SCID {} tersedia untuk peer {}",
								scid, peer
							),
							Err(e) => println!(
								"[lsp] [hold] ensure_hold_scid gagal untuk {}: {:?}",
								peer, e
							),
						}
					},
					ldk_node::Event::ChannelClosed { counterparty_node_id: Some(peer), .. } => {
						match node.drop_held_htlcs_for_peer(*peer) {
							Ok(0) => {},
							Ok(n) => println!(
								"[lsp] [hold] {} catatan HTLC tertahan dibuang untuk peer {} (channel tertutup)",
								n, peer
							),
							Err(e) => println!(
								"[lsp] [hold] drop_held_htlcs_for_peer gagal untuk {}: {:?}",
								peer, e
							),
						}
					},
					_ => {},
				}
				println!("[lsp] event: {:?}", event);
				node.event_handled().ok();
				got_event = true;
				break;
			}
			std::thread::sleep(Duration::from_millis(100));
		}
		if !got_event {
			std::thread::sleep(Duration::from_millis(100));
		}
	}

	node.stop().ok();
}

// =====================================================================
// API kendali HTTP minimal untuk mesin sewa channel (localhost saja).
//
// Aktif hanya bila LSP_CTRL_TOKEN diisi. Tanpa token, tidak ada thread
// dan tidak ada port — perilaku lama (JIT, pay-file, stop-file,
// LSP_PEER_OPEN) tidak berubah.
//
//   LSP_CTRL_LISTEN - alamat bind, bawaan "127.0.0.1:19738". HANYA alamat
//                     loopback (127.0.0.1 / [::1]) diterima; alamat lain
//                     ditolak dan API nonaktif.
//   LSP_CTRL_TOKEN  - token akses; semua endpoint wajib mengirim header
//                     "X-LSP-CTRL-TOKEN" yang sama.
//
// Endpoint (semua JSON):
//   GET  /sehat                  -> {"ok":true,"node_id":"..."}
//   POST /invoice                {amount_msat, description?, expiry_secs?}
//                                -> {"invoice":"...","payment_hash":"..."}
//   GET  /invoice/{payment_hash} -> {"status":"pending"|"succeeded"|"failed",
//                                    "amount_msat":...} (404 bila belum ada)
//   POST /open-channel           {peer_id, addr?, capacity_sats, push_msat?}
//                                -> {"user_channel_id":"...","peer_id":"..."}
//                                (channel PRIVAT, seperti LSP_PEER_OPEN)
//   GET  /channels               -> {"channels":[{user_channel_id,
//                                    channel_id, counterparty_node_id,
//                                    channel_value_sats, confirmations,
//                                    confirmations_required, is_channel_ready,
//                                    is_usable, is_outbound,
//                                    outbound_capacity_msat,
//                                    inbound_capacity_msat}]}
//   POST /close-channel          {user_channel_id, counterparty_node_id?,
//                                 force?} -> {"ok":true}
//   GET  /balances               -> {"total_onchain_balance_sats":...,
//                                    "spendable_onchain_balance_sats":...,
//                                    "total_anchor_channels_reserve_sats":...}
//   POST /refund-onchain         {address, amount_nusan, reference,
//                                 confirm?, fee_rate_sat_per_kwu?}
//                                -> refund on-chain dari float LSP untuk
//                                   kelebihan transfer (lihat bagian
//                                   "Refund on-chain" di bawah). Tanpa
//                                   confirm:true hanya validasi (dry-run).
//                                   Mati total (403) tanpa env
//                                   LSP_REFUND_MAX_NUSAN yang valid.
//   POST /check-receive          {node_id?, invoice?, amount_msat?}
//                                -> pagar ruang terima buyer (jalan A
//                                   NuxP2P): bisa/tidak, ruang terima
//                                   channel usable terbesar, jalur
//                                   "channel"|"jit"|"tidak_bisa", alasan.
//                                   Lihat ctrl_check_receive.
//   GET  /channel-yatim/{node_id} -> {"node_id":"...","channels":[
//                                    {channel_id, funding_txid,
//                                    funding_vout, saldo_klien_nusan,
//                                    status:"terbuka"|"tertutup",
//                                    tx_penutup:null}]} — deteksi channel
//                                    yatim untuk pemulihan saldo ELNUX;
//                                    lihat "Registry channel yatim".
//
// Catatan open-channel vs HP (verifikasi source, 25 Nov 2026):
// HP tidak bisa di-dial — pembeli harus sudah TERHUBUNG ke LSP dulu
// (boot normal ELNUX sudah begitu). `Node::open_channel` memakai koneksi
// yang sudah ada bila peer terhubung: `open_channel_inner`
// (src/lib.rs:1102) memanggil `connect_peer_if_necessary`, yang langsung
// Ok tanpa dial bila `peer_manager.peer_by_node_id()` menemukan peer
// (src/connection.rs:40-48). Jalur JIT LSPS2 mengandalkan hal yang sama
// dan justru GAGAL bila peer tidak terhubung (src/liquidity.rs:731-740).
// Karena itu `addr` di endpoint ini OPSIONAL: bila peer sudah terhubung,
// alamat soket aktif dari `list_peers()` dipakai (tidak pernah di-dial
// selama koneksi hidup); bila peer belum terhubung dan `addr` tidak
// diisi, endpoint mengembalikan 409 peer_not_connected tanpa mencoba
// dial. Bila `addr` diisi, perilaku bawaan `open_channel` berlaku
// (pakai koneksi lama bila ada, dial bila belum).
//
// Catatan channel_id: `ChannelDetails.channel_id` TIDAK persisten (berubah
// sekali selama hidup channel) — kunci stabilnya `user_channel_id`.
// `POST /open-channel` mengembalikan `user_channel_id`; `channel_id`
// baru bermakna sesudah funding dinegosiasikan (lihat `GET /channels`).
// =====================================================================

fn ctrl_hex(bytes: &[u8]) -> String {
	let mut s = String::with_capacity(bytes.len() * 2);
	for b in bytes {
		s.push_str(&format!("{:02x}", b));
	}
	s
}

fn ctrl_parse_hex32(s: &str) -> Option<[u8; 32]> {
	let s = s.trim();
	if s.len() != 64 || !s.chars().all(|c| c.is_ascii_hexdigit()) {
		return None;
	}
	let mut out = [0u8; 32];
	for i in 0..32 {
		out[i] = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).ok()?;
	}
	Some(out)
}

/// Terima hanya alamat loopback; kembalikan None untuk yang lain
/// (termasuk alamat yang tidak bisa di-parse).
fn ctrl_listen_addr(listen: &str) -> Option<std::net::SocketAddr> {
	let addr = std::net::SocketAddr::from_str(listen.trim()).ok()?;
	if addr.ip().is_loopback() {
		Some(addr)
	} else {
		None
	}
}

fn ctrl_json(status: u16, body: serde_json::Value) -> (u16, String) {
	(status, serde_json::to_string(&body).unwrap_or_else(|_| "{\"ok\":false}".to_string()))
}

fn ctrl_err(status: u16, code: &str, message: &str) -> (u16, String) {
	ctrl_json(status, serde_json::json!({"ok": false, "error": code, "message": message}))
}

fn ctrl_parse_body(body: &[u8]) -> Result<serde_json::Value, (u16, String)> {
	if body.is_empty() {
		return Ok(serde_json::json!({}));
	}
	serde_json::from_slice(body)
		.map_err(|e| ctrl_err(400, "bad_json", &format!("body JSON tidak valid: {}", e)))
}

/// Keadaan bersama API kendali: registry yatim, registry refund
/// idempoten, batas refund dari env, dan network node (validasi alamat).
struct CtrlState {
	registry: std::sync::Arc<std::sync::Mutex<YatimRegistry>>,
	refund: std::sync::Arc<std::sync::Mutex<RefundRegistry>>,
	refund_max_nusan: Option<u64>,
	network: Network,
}

fn ctrl_route(
	node: &std::sync::Arc<ldk_node::Node>, method: &str, path: &str, body: &[u8],
	state: &CtrlState,
) -> (u16, String) {
	let registry = &state.registry;
	match (method, path) {
		("GET", "/sehat") => ctrl_json(
			200,
			serde_json::json!({"ok": true, "node_id": node.node_id().to_string()}),
		),
		("POST", "/invoice") => ctrl_create_invoice(node, body),
		("GET", p) if p.starts_with("/invoice/") => {
			ctrl_invoice_status(node, &p["/invoice/".len()..])
		},
		("POST", "/open-channel") => ctrl_open_channel(node, body),
		("GET", "/channels") => ctrl_list_channels(node),
		("POST", "/close-channel") => ctrl_close_channel(node, body),
		("GET", "/balances") => ctrl_balances(node),
		("POST", "/fail-held-htlc") => ctrl_fail_held_htlc(node, body),
		("POST", "/check-receive") => ctrl_check_receive(node, body),
		("POST", "/refund-onchain") => ctrl_refund_onchain(node, state, body),
		// Fase 1 — penahan HTLC (loopback saja, seperti endpoint kendali lain).
		("GET", "/address") => match node.onchain_payment().new_address() {
			Ok(addr) => ctrl_json(
				200,
				serde_json::json!({"ok": true, "address": addr.to_string()}),
			),
			Err(e) => ctrl_err(500, "address_failed", &format!("{:?}", e)),
		},
		("POST", "/hold-scid") => ctrl_hold_scid(node, body),
		("GET", p) if p.starts_with("/hold-scid/") => {
			ctrl_get_hold_scid(node, &p["/hold-scid/".len()..])
		},
		("GET", "/hold-scids") => ctrl_list_hold_scids(node),
		("GET", "/held-htlcs") => ctrl_held_htlcs(node),
		("POST", "/release-held") => ctrl_release_held(node, body),
		("POST", "/release-one") => ctrl_release_one(node, body),
		("GET", p) if p.starts_with("/channel-yatim/") => {
			ctrl_channel_yatim(node, registry, &p["/channel-yatim/".len()..])
		},
		_ => ctrl_err(404, "not_found", "endpoint tidak dikenal"),
	}
}

fn ctrl_create_invoice(node: &std::sync::Arc<ldk_node::Node>, body: &[u8]) -> (u16, String) {
	let v = match ctrl_parse_body(body) {
		Ok(v) => v,
		Err(e) => return e,
	};
	let amount_msat = match v.get("amount_msat").and_then(|x| x.as_u64()) {
		Some(a) if a > 0 => a,
		_ => return ctrl_err(400, "bad_amount", "amount_msat wajib diisi (>0)"),
	};
	let description = v
		.get("description")
		.and_then(|x| x.as_str())
		.unwrap_or("Sewa channel ELNUX")
		.to_string();
	if description.is_empty() {
		return ctrl_err(400, "bad_description", "description tidak boleh kosong");
	}
	let expiry_secs = v
		.get("expiry_secs")
		.and_then(|x| x.as_u64())
		.unwrap_or(3600)
		.clamp(60, 604_800) as u32;
	let desc_inner = match ldk_node::lightning_invoice::Description::new(description) {
		Ok(d) => d,
		Err(_) => {
			return ctrl_err(
				400,
				"bad_description",
				"description terlalu panjang (maks 639 byte)",
			);
		},
	};
	let desc = ldk_node::lightning_invoice::Bolt11InvoiceDescription::Direct(desc_inner);
	match node.bolt11_payment().receive(amount_msat, &desc, expiry_secs) {
		Ok(invoice) => {
			ctrl_json(
				200,
				serde_json::json!({
					"invoice": invoice.to_string(),
					"payment_hash": invoice.payment_hash().to_string(),
				}),
			)
		},
		Err(e) => ctrl_err(500, "invoice_failed", &format!("gagal membuat invoice: {:?}", e)),
	}
}

fn ctrl_invoice_status(node: &std::sync::Arc<ldk_node::Node>, hash_hex: &str) -> (u16, String) {
	let hash = match ctrl_parse_hex32(hash_hex) {
		Some(h) => h,
		None => {
			return ctrl_err(400, "bad_hash", "payment_hash harus hex 64 karakter");
		},
	};
	for p in node.list_payments() {
		if p.id.0 == hash {
			let status = match p.status {
				ldk_node::payment::PaymentStatus::Pending => "pending",
				ldk_node::payment::PaymentStatus::Succeeded => "succeeded",
				ldk_node::payment::PaymentStatus::Failed => "failed",
			};
			return ctrl_json(
				200,
				serde_json::json!({"status": status, "amount_msat": p.amount_msat}),
			);
		}
	}
	ctrl_err(404, "not_found", "tidak ada pembayaran dengan hash itu (belum dibayar)")
}

/// Fail-cepat (off-chain) untuk HTLC JIT yang tertahan.
///
/// Body: `{"payment_hash": "<64 heks>"}` — hash dari HP pengirim (baris
/// riwayat). Me-fail-kan SEMUA HTLC tertahan untuk hash itu (MPP bisa
/// punya beberapa). 200 bila ≥1 berhasil di-fail-kan; 404 bila tidak ada
/// HTLC tertahan untuk hash itu. Peringatan: sesudah di-fail-kan,
/// pembayaran itu tidak bisa lagi berhasil — pengirim harus bayar ulang
/// dengan invoice baru. Hanya mencatat HTLC yang dicegat sejak proses
/// ini berjalan (lihat `HeldHtlcMap` di `src/types.rs`).
fn ctrl_fail_held_htlc(node: &std::sync::Arc<ldk_node::Node>, body: &[u8]) -> (u16, String) {
	let v = match ctrl_parse_body(body) {
		Ok(v) => v,
		Err(e) => return e,
	};
	let hash_hex = match v.get("payment_hash").and_then(|x| x.as_str()) {
		Some(s) if !s.trim().is_empty() => s.trim(),
		_ => {
			return ctrl_err(
				400,
				"bad_payment_hash",
				"payment_hash wajib diisi (64 karakter heks)",
			)
		},
	};
	let hash_bytes = match ctrl_parse_hex32(hash_hex) {
		Some(b) => b,
		None => {
			return ctrl_err(
				400,
				"bad_payment_hash",
				"payment_hash harus 64 karakter heks",
			)
		},
	};
	let payment_hash = ldk_node::lightning_types::payment::PaymentHash(hash_bytes);
	let failed = node.fail_held_htlc(payment_hash);
	if failed == 0 {
		return ctrl_err(
			404,
			"not_held",
			"tidak ada HTLC tertahan untuk payment_hash itu (sudah ter-forward / gagal / dicegat sebelum proses berjalan)",
		);
	}
	ctrl_json(
		200,
		serde_json::json!({
			"ok": true,
			"failed_htlcs": failed,
			"payment_hash": hash_hex,
		}),
	)
}

// =====================================================================
// Fase 1 — penahan HTLC: endpoint kendali registry hold-SCID +
// observabilitas HTLC tertahan. (Loopback-only seperti endpoint kendali
// lain; dipakai operator / mesin sewa / lab — bukan oleh HP langsung.)
// =====================================================================

fn ctrl_parse_peer_id(v: &serde_json::Value) -> Option<ldk_node::bitcoin::secp256k1::PublicKey> {
	v.get("peer_id")
		.and_then(|x| x.as_str())
		.and_then(|s| ldk_node::bitcoin::secp256k1::PublicKey::from_str(s).ok())
}

/// POST /hold-scid {"peer_id": "<hex 66>", "cltv_delta": 144?}
/// -> {"ok": true, "hold_scid": N, "peer_id": "...", "cltv_delta": 144}
///
/// Mendaftarkan hold-SCID baru untuk peer (SCID lama peer itu, bila ada,
/// tetap berlaku — tiap invoice memakai SCID yang terdaftar saat invoice
/// dibuat). `cltv_delta` opsional (bawaan 144); wajib >= 48
/// (rust-lightning menolak HTLC di bawah itu).
fn ctrl_hold_scid(node: &std::sync::Arc<ldk_node::Node>, body: &[u8]) -> (u16, String) {
	let v = match ctrl_parse_body(body) {
		Ok(v) => v,
		Err(e) => return e,
	};
	let peer_id = match ctrl_parse_peer_id(&v) {
		Some(pk) => pk,
		None => {
			return ctrl_err(400, "bad_peer_id", "peer_id harus hex 66 karakter (node id)");
		},
	};
	let cltv_delta = match v.get("cltv_delta").and_then(|x| x.as_u64()) {
		None => 144,
		Some(d) => d,
	};
	if cltv_delta < 48 || cltv_delta > 65_535 {
		return ctrl_err(
			400,
			"bad_cltv_delta",
			"cltv_delta wajib 48..65535 (minimum rust-lightning 48; target 144)",
		);
	}
	match node.register_hold_scid(peer_id, cltv_delta as u16) {
		Ok(scid) => ctrl_json(
			200,
			serde_json::json!({
				"ok": true,
				"hold_scid": scid,
				"peer_id": peer_id.to_string(),
				"cltv_delta": cltv_delta,
			}),
		),
		Err(e) => ctrl_err(500, "hold_scid_failed", &format!("{:?}", e)),
	}
}

/// GET /hold-scid/<node_id hex 66> -> {"ok": true, "hold_scid": N, "cltv_delta": 144}
/// Dipakai penerima (lewat mesin sewa / operator) untuk mengambil hold-SCID
/// + delta yang harus dipakai invoice hold-nya. 404 bila peer belum punya
/// hold-SCID (belum pernah ChannelReady / register).
fn ctrl_get_hold_scid(node: &std::sync::Arc<ldk_node::Node>, peer_hex: &str) -> (u16, String) {
	let peer_id = match ldk_node::bitcoin::secp256k1::PublicKey::from_str(peer_hex.trim()) {
		Ok(pk) => pk,
		Err(_) => {
			return ctrl_err(400, "bad_peer_id", "peer_id harus hex 66 karakter (node id)");
		},
	};
	match node.get_hold_scid(peer_id) {
		Ok(Some((scid, cltv_delta))) => ctrl_json(
			200,
			serde_json::json!({
				"ok": true,
				"hold_scid": scid,
				"peer_id": peer_id.to_string(),
				"cltv_delta": cltv_delta,
			}),
		),
		Ok(None) => ctrl_err(
			404,
			"no_hold_scid",
			"peer belum punya hold-SCID (belum pernah ChannelReady / register)",
		),
		Err(e) => ctrl_err(500, "hold_scid_failed", &format!("{:?}", e)),
	}
}

/// GET /hold-scids -> {"ok": true, "hold_scids": [{...}]}
fn ctrl_list_hold_scids(node: &std::sync::Arc<ldk_node::Node>) -> (u16, String) {
	match node.list_hold_scids() {
		Ok(scids) => ctrl_json(
			200,
			serde_json::json!({
				"ok": true,
				"hold_scids": scids
					.iter()
					.map(|(scid, peer, delta)| serde_json::json!({
						"hold_scid": scid,
						"peer_id": peer.to_string(),
						"cltv_delta": delta,
					}))
					.collect::<Vec<_>>(),
			}),
		),
		Err(e) => ctrl_err(500, "hold_scids_failed", &format!("{:?}", e)),
	}
}

/// GET /held-htlcs -> {"ok": true, "held": [...]} — observabilitas: daftar
/// HTLC yang sedang ditahan (pemicu FCM di produksi akan membaca ini).
/// Tiap entri memuat umur blok + perkiraan kedaluwarsa (lihat runbook).
fn ctrl_held_htlcs(node: &std::sync::Arc<ldk_node::Node>) -> (u16, String) {
	match node.list_held_htlcs() {
		Ok(held) => ctrl_json(
			200,
			serde_json::json!({
				"ok": true,
				"held": held
					.iter()
					.map(|h| serde_json::json!({
						"intercept_id": ctrl_hex(&h.intercept_id),
						"peer_id": h.counterparty_node_id.to_string(),
						"channel_id": h.channel_id.map(|c| ctrl_hex(&c.0)),
						"payment_hash": ctrl_hex(&h.payment_hash.0),
						"amount_msat": h.amount_msat,
						"held_at_unix_secs": h.held_at_unix_secs,
						"held_at_height": h.held_at_height,
						"cltv_delta": h.cltv_delta,
						"expiry_height_estimate": h.expiry_height_estimate,
						"age_blocks": h.age_blocks,
					}))
					.collect::<Vec<_>>(),
			}),
		),
		Err(e) => ctrl_err(500, "held_htlcs_failed", &format!("{:?}", e)),
	}
}

/// POST /release-held {"peer_id": "<hex 66>"} -> {"ok": true, "released": N, "errors": [...]}
fn ctrl_release_held(node: &std::sync::Arc<ldk_node::Node>, body: &[u8]) -> (u16, String) {
	let v = match ctrl_parse_body(body) {
		Ok(v) => v,
		Err(e) => return e,
	};
	let peer_id = match ctrl_parse_peer_id(&v) {
		Some(pk) => pk,
		None => {
			return ctrl_err(400, "bad_peer_id", "peer_id harus hex 66 karakter (node id)");
		},
	};
	match node.release_held_htlcs_for_peer(peer_id) {
		Ok((released, errors)) => ctrl_json(
			200,
			serde_json::json!({
				"ok": true,
				"released": released,
				"errors": errors,
			}),
		),
		Err(e) => ctrl_err(500, "release_failed", &format!("{:?}", e)),
	}
}

/// POST /release-one {"intercept_id": "<hex 64>", "peer_id": "<hex 66>", "amount_msat": N}
/// -> {"ok": true} — lepas satu HTLC tertahan berdasarkan nilai yang dicatat
/// operator (berguna pasca-restart bila catatan held sempat hilang: HTLC-nya
/// sendiri selamat di `ChannelManager`).
fn ctrl_release_one(node: &std::sync::Arc<ldk_node::Node>, body: &[u8]) -> (u16, String) {
	let v = match ctrl_parse_body(body) {
		Ok(v) => v,
		Err(e) => return e,
	};
	let peer_id = match ctrl_parse_peer_id(&v) {
		Some(pk) => pk,
		None => {
			return ctrl_err(400, "bad_peer_id", "peer_id harus hex 66 karakter (node id)");
		},
	};
	let intercept_id = match v
		.get("intercept_id")
		.and_then(|x| x.as_str())
		.and_then(|s| ctrl_parse_hex32(s))
	{
		Some(id) => id,
		None => {
			return ctrl_err(
				400,
				"bad_intercept_id",
				"intercept_id harus hex 64 karakter",
			);
		},
	};
	let amount_msat = match v.get("amount_msat").and_then(|x| x.as_u64()) {
		Some(a) if a > 0 => a,
		_ => return ctrl_err(400, "bad_amount", "amount_msat wajib diisi (>0)"),
	};
	match node.release_held_htlc_by_id(intercept_id, peer_id, amount_msat) {
		Ok(()) => ctrl_json(200, serde_json::json!({"ok": true})),
		Err(e) => ctrl_err(500, "release_one_failed", &e),
	}
}

fn ctrl_open_channel(node: &std::sync::Arc<ldk_node::Node>, body: &[u8]) -> (u16, String) {
	let v = match ctrl_parse_body(body) {
		Ok(v) => v,
		Err(e) => return e,
	};
	let peer_id = match v
		.get("peer_id")
		.and_then(|x| x.as_str())
		.and_then(|s| ldk_node::bitcoin::secp256k1::PublicKey::from_str(s).ok())
	{
		Some(pk) => pk,
		None => {
			return ctrl_err(400, "bad_peer_id", "peer_id harus hex 66 karakter (node id)");
		},
	};
	let capacity_sats = match v.get("capacity_sats").and_then(|x| x.as_u64()) {
		Some(c) if c > 0 => c,
		_ => return ctrl_err(400, "bad_capacity", "capacity_sats wajib diisi (>0)"),
	};
	let push_msat = v.get("push_msat").and_then(|x| x.as_u64()).unwrap_or(0);
	// Alamat: bila diisi, pakai itu; bila tidak, peer WAJIB sudah terhubung
	// dan alamat soket aktifnya dipakai (tidak pernah di-dial — lihat
	// catatan di atas).
	let addr = match v.get("addr").and_then(|x| x.as_str()) {
		Some(a) => match SocketAddress::from_str(a) {
			Ok(sa) => sa,
			Err(_) => return ctrl_err(400, "bad_addr", "addr harus host:port"),
		},
		None => match node
			.list_peers()
			.into_iter()
			.find(|p| p.node_id == peer_id && p.is_connected)
		{
			Some(p) => p.address,
			None => {
				return ctrl_err(
					409,
					"peer_not_connected",
					"peer belum terhubung ke LSP (HP harus boot dan terhubung dulu); addr tidak diisi sehingga tidak ada yang bisa di-dial",
				);
			},
		},
	};
	match node.open_channel(peer_id, addr, capacity_sats, Some(push_msat), None) {
		Ok(user_channel_id) => ctrl_json(
			200,
			serde_json::json!({
				"user_channel_id": user_channel_id.0.to_string(),
				"peer_id": peer_id.to_string(),
			}),
		),
		Err(ldk_node::NodeError::ConnectionFailed) => ctrl_err(
			409,
			"peer_not_connected",
			"koneksi ke peer gagal (peer tidak terhubung / tidak bisa di-dial)",
		),
		Err(ldk_node::NodeError::InsufficientFunds) => ctrl_err(
			402,
			"insufficient_funds",
			"saldo on-chain LSP tidak cukup untuk channel sebesar ini",
		),
		Err(e) => {
			ctrl_err(500, "open_failed", &format!("gagal membuka channel: {:?}", e))
		},
	}
}

fn ctrl_list_channels(node: &std::sync::Arc<ldk_node::Node>) -> (u16, String) {
	let channels: Vec<serde_json::Value> = node
		.list_channels()
		.into_iter()
		.map(|ch| {
			serde_json::json!({
				"user_channel_id": ch.user_channel_id.0.to_string(),
				"channel_id": ctrl_hex(&ch.channel_id.0),
				"counterparty_node_id": ch.counterparty_node_id.to_string(),
				"channel_value_sats": ch.channel_value_sats,
				"confirmations": ch.confirmations,
				"confirmations_required": ch.confirmations_required,
				"is_channel_ready": ch.is_channel_ready,
				"is_usable": ch.is_usable,
				"is_outbound": ch.is_outbound,
				"outbound_capacity_msat": ch.outbound_capacity_msat,
				"inbound_capacity_msat": ch.inbound_capacity_msat,
			})
		})
		.collect();
	ctrl_json(200, serde_json::json!({"channels": channels}))
}

// =====================================================================
// Pagar ruang terima buyer — POST /check-receive (jalan A NuxP2P).
//
// Latar: trade Lightning 350 NUX macet di ujung karena channel buyer
// penuh modal sendiri (ruang terima nol); invoice biasa buyer diteruskan
// ke channel penuh dan HTLC menggantung sesudah rupiah berpindah.
// Gateway NuxP2P bertanya ke sini SEBELUM escrow dikunci (saat invoice
// buyer diserahkan + sekali lagi sebelum hold diminta). LSP satu-satunya
// pihak yang tahu pasti saldo outbound ke channel-channel buyer dan
// apakah invoice terdaftar intercept JIT / hold-SCID.
//
// Request (JSON, header X-LSP-CTRL-TOKEN seperti endpoint kendali lain):
//   {"node_id": "<hex 66>", "amount_msat": N}
//   {"invoice": "lnnu...", "amount_msat": N?}   (node + nominal dari
//                                                invoice; amount_msat
//                                                bila diisi wajib sama)
//   Keduanya boleh diisi; node_id wajib sama dengan payee invoice.
//   "peer_id" diterima sebagai alias "node_id".
//
// Response 200 (JSON):
//   {"ok": true, "node_id": "...", "amount_msat": N,
//    "can_receive": bool,              // ada jalur yang bisa mendarat
//    "path": "channel"|"jit"|"tidak_bisa",
//    "largest_usable_outbound_msat": N, // ruang terima channel usable
//                                       // terbesar (outbound LSP)
//    "usable_channel_count": N, "channel_count": N,
//    "peer_known": bool, "peer_connected": bool,
//    "jit_min_payment_msat": N, "jit_max_payment_msat": N,
//    "invoice_kind": "hold"|"jit"|"biasa"|null,
//    "can_receive_via_this_invoice": bool|null,
//    "reason": "..."}
//   "path":"jit" berarti pembayaran sebesar itu BISA mendarat lewat
//   channel JIT baru (dalam plafon JIT) — tetapi hanya dengan invoice
//   JIT; invoice tahan/biasa yang sudah terbit tidak berubah jadi JIT,
//   itu dibedakan `can_receive_via_this_invoice`.
// Error 400: bad_json, bad_node_id, bad_invoice, bad_amount,
//   amount_mismatch, node_mismatch, missing_target.
// =====================================================================

#[derive(Debug, PartialEq)]
struct ReceiveVerdict {
	can_receive: bool,
	path: &'static str,
	largest_usable_outbound_msat: u64,
	usable_channel_count: usize,
	channel_count: usize,
	reason: String,
}

/// Logika murni pagar ruang terima. `channels` = (is_usable,
/// outbound_capacity_msat) tiap channel LSP ke node tujuan — outbound
/// LSP adalah ruang terima buyer. Satu HTLC settle mendarat utuh di
/// SATU channel (bukan gabungan), jadi yang menentukan adalah channel
/// usable TERBESAR, bukan jumlahnya. Channel tidak usable (peer
/// offline / belum ready) tidak dihitung: HTLC ke sana menggantung.
fn check_receive_logic(
	channels: &[(bool, u64)], amount_msat: u64, jit_min_msat: u64, jit_cap_msat: u64,
) -> ReceiveVerdict {
	let usable: Vec<u64> =
		channels.iter().filter(|(u, _)| *u).map(|(_, cap)| *cap).collect();
	let largest = usable.iter().copied().max().unwrap_or(0);
	let base = ReceiveVerdict {
		can_receive: false,
		path: "tidak_bisa",
		largest_usable_outbound_msat: largest,
		usable_channel_count: usable.len(),
		channel_count: channels.len(),
		reason: String::new(),
	};
	if largest >= amount_msat {
		return ReceiveVerdict {
			can_receive: true,
			path: "channel",
			reason: format!(
				"ruang terima channel usable terbesar {} msat cukup untuk {} msat",
				largest, amount_msat
			),
			..base
		};
	}
	if amount_msat > jit_cap_msat {
		return ReceiveVerdict {
			reason: format!(
				"ruang terima terbesar {} msat kurang dari {} msat dan nominal di atas plafon JIT {} msat",
				largest, amount_msat, jit_cap_msat
			),
			..base
		};
	}
	if amount_msat < jit_min_msat {
		return ReceiveVerdict {
			reason: format!(
				"ruang terima terbesar {} msat kurang dari {} msat dan nominal di bawah minimum JIT {} msat",
				largest, amount_msat, jit_min_msat
			),
			..base
		};
	}
	let sebab = if channels.is_empty() {
		"node tujuan belum punya channel di LSP ini".to_string()
	} else if usable.is_empty() {
		"channel ke node tujuan ada tapi tidak ada yang usable (peer offline / belum ready)"
			.to_string()
	} else {
		format!("ruang terima channel usable terbesar {} msat kurang dari {} msat", largest, amount_msat)
	};
	ReceiveVerdict {
		can_receive: true,
		path: "jit",
		reason: format!(
			"{}; pembayaran bisa mendarat lewat channel JIT baru (plafon JIT {} msat) dengan invoice JIT, penerima wajib online saat dibayar",
			sebab, jit_cap_msat
		),
		..base
	}
}

fn ctrl_check_receive(node: &std::sync::Arc<ldk_node::Node>, body: &[u8]) -> (u16, String) {
	let v = match ctrl_parse_body(body) {
		Ok(v) => v,
		Err(e) => return e,
	};
	let body_node = match v.get("node_id").or_else(|| v.get("peer_id")) {
		None => None,
		Some(x) => match x
			.as_str()
			.and_then(|s| ldk_node::bitcoin::secp256k1::PublicKey::from_str(s.trim()).ok())
		{
			Some(pk) => Some(pk),
			None => {
				return ctrl_err(400, "bad_node_id", "node_id harus hex 66 karakter (node id)")
			},
		},
	};
	// amount_msat: number atau string desimal (gateway mengirim
	// string, konvensi int64-safe koordinator).
	let body_amount = match v.get("amount_msat") {
		None => None,
		Some(x) => {
			let parsed = x.as_u64().or_else(|| {
				x.as_str().and_then(|s| s.trim().parse::<u64>().ok())
			});
			match parsed {
				Some(a) if a > 0 => Some(a),
				_ => return ctrl_err(400, "bad_amount", "amount_msat wajib bilangan >0"),
			}
		},
	};

	// Invoice (opsional): payee = node tujuan, nominal + klasifikasi
	// route hint (hold-SCID terdaftar / intercept JIT / biasa).
	let mut invoice_kind: Option<&'static str> = None;
	let mut target = body_node;
	let mut amount_msat = body_amount;
	if let Some(inv_str) = v.get("invoice") {
		let inv_str = match inv_str.as_str() {
			Some(s) => s.trim(),
			None => return ctrl_err(400, "bad_invoice", "invoice harus string bolt11"),
		};
		let invoice: ldk_node::lightning_invoice::Bolt11Invoice = match inv_str.parse() {
			Ok(i) => i,
			Err(e) => {
				return ctrl_err(400, "bad_invoice", &format!("invoice tidak valid: {:?}", e))
			},
		};
		let payee = invoice.recover_payee_pub_key();
		if let Some(bn) = body_node {
			if bn != payee {
				return ctrl_err(
					400,
					"node_mismatch",
					"node_id tidak sama dengan payee invoice",
				);
			}
		}
		target = Some(payee);
		if let Some(inv_amount) = invoice.amount_milli_satoshis() {
			if let Some(ba) = body_amount {
				if ba != inv_amount {
					return ctrl_err(
						400,
						"amount_mismatch",
						"amount_msat tidak sama dengan nominal invoice",
					);
				}
			}
			amount_msat = Some(inv_amount);
		}
		let channels_now = node.list_channels();
		let hold_scids = node.list_hold_scids().unwrap_or_default();
		let mut kind = "biasa";
		for hint in invoice.route_hints() {
			for hop in &hint.0 {
				if hop.src_node_id != node.node_id() {
					continue;
				}
				if hold_scids.iter().any(|(scid, peer, _)| *scid == hop.short_channel_id && *peer == payee) {
					kind = "hold";
				} else if channels_now.iter().any(|ch| {
					ch.counterparty_node_id == payee
						&& (ch.short_channel_id == Some(hop.short_channel_id)
							|| ch.outbound_scid_alias == Some(hop.short_channel_id))
				}) {
					// Hint ke channel asli yang sudah ada: invoice biasa.
					kind = "biasa";
				} else if kind != "hold" {
					// Hint via LSP ini dengan SCID tak dikenal: intercept JIT.
					kind = "jit";
				}
			}
		}
		invoice_kind = Some(kind);
	}

	let target = match target {
		Some(t) => t,
		None => {
			return ctrl_err(
				400,
				"missing_target",
				"node_id atau invoice wajib diisi",
			)
		},
	};
	let amount_msat = match amount_msat {
		Some(a) if a > 0 => a,
		_ => return ctrl_err(400, "bad_amount", "amount_msat wajib diisi (>0)"),
	};

	let channels: Vec<(bool, u64)> = node
		.list_channels()
		.into_iter()
		.filter(|ch| ch.counterparty_node_id == target)
		.map(|ch| (ch.is_usable, ch.outbound_capacity_msat))
		.collect();
	let peer_connected =
		node.list_peers().iter().any(|p| p.node_id == target && p.is_connected);
	let peer_known = !channels.is_empty()
		|| peer_connected
		|| node
			.list_hold_scids()
			.map(|list| list.iter().any(|(_, peer, _)| *peer == target))
			.unwrap_or(false);

	let verdict = check_receive_logic(
		&channels,
		amount_msat,
		LSP_JIT_MIN_PAYMENT_MSAT,
		LSP_JIT_MAX_PAYMENT_MSAT,
	);
	let can_via_invoice: Option<bool> = invoice_kind.map(|kind| match verdict.path {
		"channel" => true,
		"jit" => kind == "jit",
		_ => false,
	});
	let mut reason = verdict.reason.clone();
	if verdict.path == "jit" {
		match invoice_kind {
			Some("hold") => reason.push_str(
				"; invoice tahan ini tidak membuka channel — buyer perlu invoice JIT baru",
			),
			Some("biasa") => reason.push_str(
				"; invoice biasa ini akan menggantung di channel penuh — buyer perlu invoice JIT baru",
			),
			_ => {},
		}
	}
	ctrl_json(
		200,
		serde_json::json!({
			"ok": true,
			"node_id": target.to_string(),
			"amount_msat": amount_msat,
			"can_receive": verdict.can_receive,
			"path": verdict.path,
			"largest_usable_outbound_msat": verdict.largest_usable_outbound_msat,
			"usable_channel_count": verdict.usable_channel_count,
			"channel_count": verdict.channel_count,
			"peer_known": peer_known,
			"peer_connected": peer_connected,
			"jit_min_payment_msat": LSP_JIT_MIN_PAYMENT_MSAT,
			"jit_max_payment_msat": LSP_JIT_MAX_PAYMENT_MSAT,
			"invoice_kind": invoice_kind,
			"can_receive_via_this_invoice": can_via_invoice,
			"reason": reason,
		}),
	)
}

fn ctrl_close_channel(node: &std::sync::Arc<ldk_node::Node>, body: &[u8]) -> (u16, String) {
	let v = match ctrl_parse_body(body) {
		Ok(v) => v,
		Err(e) => return e,
	};
	let user_channel_id = match v
		.get("user_channel_id")
		.and_then(|x| x.as_str())
		.and_then(|s| s.parse::<u128>().ok())
	{
		Some(id) => ldk_node::UserChannelId(id),
		None => {
			return ctrl_err(
				400,
				"bad_channel",
				"user_channel_id wajib diisi (desimal, dari /open-channel atau /channels)",
			);
		},
	};
	let force = v.get("force").and_then(|x| x.as_bool()).unwrap_or(false);
	// Counterparty: bila tidak diisi, dicari dari daftar channel.
	let counterparty = match v.get("counterparty_node_id").and_then(|x| x.as_str()) {
		Some(s) => match ldk_node::bitcoin::secp256k1::PublicKey::from_str(s) {
			Ok(pk) => Some(pk),
			Err(_) => {
				return ctrl_err(
					400,
					"bad_peer_id",
					"counterparty_node_id harus hex 66 karakter",
				);
			},
		},
		None => node
			.list_channels()
			.into_iter()
			.find(|ch| ch.user_channel_id.0 == user_channel_id.0)
			.map(|ch| ch.counterparty_node_id),
	};
	let counterparty = match counterparty {
		Some(pk) => pk,
		None => return ctrl_err(404, "not_found", "channel tidak ditemukan"),
	};
	let res = if force {
		node.force_close_channel(
			&user_channel_id,
			counterparty,
			Some("ditutup mesin sewa (masa habis)".to_string()),
		)
	} else {
		node.close_channel(&user_channel_id, counterparty)
	};
	match res {
		Ok(()) => ctrl_json(200, serde_json::json!({"ok": true, "force": force})),
		Err(e) => {
			ctrl_err(500, "close_failed", &format!("gagal menutup channel: {:?}", e))
		},
	}
}

fn ctrl_balances(node: &std::sync::Arc<ldk_node::Node>) -> (u16, String) {
	let b = node.list_balances();
	ctrl_json(
		200,
		serde_json::json!({
			"total_onchain_balance_sats": b.total_onchain_balance_sats,
			"spendable_onchain_balance_sats": b.spendable_onchain_balance_sats,
			"total_anchor_channels_reserve_sats": b.total_anchor_channels_reserve_sats,
		}),
	)
}

fn ctrl_serve(
	node: std::sync::Arc<ldk_node::Node>, addr: std::net::SocketAddr, token: String,
	state: std::sync::Arc<CtrlState>,
) {
	let listener = match std::net::TcpListener::bind(addr) {
		Ok(l) => l,
		Err(e) => {
			println!("[lsp] API kendali GAGAL bind {}: {:?}", addr, e);
			return;
		},
	};
	println!("[lsp] API kendali mendengarkan di {}", addr);
	for stream in listener.incoming() {
		match stream {
			Ok(s) => {
				let n = std::sync::Arc::clone(&node);
				let t = token.clone();
				let r = std::sync::Arc::clone(&state);
				std::thread::spawn(move || ctrl_handle_conn(s, n, t, r));
			},
			Err(e) => println!("[lsp] API kendali accept gagal: {:?}", e),
		}
	}
}

fn ctrl_handle_conn(
	mut stream: std::net::TcpStream, node: std::sync::Arc<ldk_node::Node>, token: String,
	state: std::sync::Arc<CtrlState>,
) {
	use std::io::Write;
	let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
	let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
	let (status, body) = ctrl_handle_conn_inner(&mut stream, &node, &token, &state)
		.unwrap_or_else(|| ctrl_err(400, "bad_request", "request HTTP tidak valid"));
	let reason = match status {
		200 => "OK",
		400 => "Bad Request",
		401 => "Unauthorized",
		402 => "Payment Required",
		403 => "Forbidden",
		404 => "Not Found",
		409 => "Conflict",
		_ => "Internal Server Error",
	};
	let resp = format!(
		"HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
		status, reason, body.len(), body
	);
	let _ = stream.write_all(resp.as_bytes());
}

fn ctrl_handle_conn_inner(
	stream: &mut std::net::TcpStream, node: &std::sync::Arc<ldk_node::Node>, token: &str,
	state: &CtrlState,
) -> Option<(u16, String)> {
	use std::io::Read;
	// Baca header (dibatasi 16 KiB) sampai baris kosong.
	let mut raw: Vec<u8> = Vec::new();
	let mut buf = [0u8; 1024];
	loop {
		let n = stream.read(&mut buf).ok()?;
		if n == 0 {
			return None;
		}
		raw.extend_from_slice(&buf[..n]);
		if raw.len() > 16 * 1024 {
			return Some(ctrl_err(400, "too_large", "header terlalu besar"));
		}
		if raw.windows(4).any(|w| w == b"\r\n\r\n") {
			break;
		}
	}
	let header_end = raw.windows(4).position(|w| w == b"\r\n\r\n")? + 4;
	let header_text = std::str::from_utf8(&raw[..header_end]).ok()?;
	let mut lines = header_text.lines();
	let request_line = lines.next()?;
	let mut parts = request_line.split_whitespace();
	let method = parts.next()?;
	let path = parts.next()?;
	let mut content_length: usize = 0;
	let mut req_token: Option<String> = None;
	for line in lines {
		if line.is_empty() {
			break;
		}
		if let Some((k, v)) = line.split_once(':') {
			let k = k.trim().to_ascii_lowercase();
			let v = v.trim();
			if k == "content-length" {
				content_length = v.parse().unwrap_or(0);
			} else if k == "x-lsp-ctrl-token" {
				req_token = Some(v.to_string());
			}
		}
	}
	if content_length > 1024 * 1024 {
		return Some(ctrl_err(400, "too_large", "body terlalu besar"));
	}
	let mut body = raw[header_end..].to_vec();
	while body.len() < content_length {
		let n = stream.read(&mut buf).ok()?;
		if n == 0 {
			break;
		}
		body.extend_from_slice(&buf[..n]);
	}
	body.truncate(content_length);
	// Auth dulu, sebelum routing apa pun.
	match req_token {
		Some(t) if t == token => {},
		_ => {
			return Some(ctrl_err(
				401,
				"unauthorized",
				"header X-LSP-CTRL-TOKEN tidak ada / salah",
			));
		},
	}
	Some(ctrl_route(node, method, path, &body, state))
}

// =====================================================================
// Registry channel yatim + endpoint deteksi pemulihan saldo ELNUX.
//
// Latar (rancangan pemulihan saldo ELNUX, Jalur A berbantuan server):
// user yang menghapus aplikasi lalu memulihkan frasa kehilangan state
// channel; channel-nya di LSP menjadi yatim dan tertutup paksa otomatis
// saat klien hasil restore menyambung lagi. ELNUX hasil restore bertanya
// lewat mesin sewa (tanda tangan node) channel apa saja yang dimiliki
// Node ID-nya di LSP ini, lalu menyapu saldo `to_remote` dari commitment
// tx hanya dengan frasanya. Endpoint kendali di sini sumber datanya.
//
// Kenapa registry persisten: channel tertutup hilang dari
// `list_channels`, jadi snapshot channel (peer, channel_id, funding txo,
// saldo klien terakhir) disimpan atomik di `<storage>/channel_yatim.json`
// dan selamat restart. Snapshot diambil saat start, berkala 2 detik, dan
// pada event ChannelReady/PaymentReceived/PaymentSuccessful/
// PaymentForwarded; penutupan ditandai HANYA dari event ChannelClosed.
//
// Data yang TIDAK tersedia dari LDK (terverifikasi source rust-lightning
// 0.2.0): event ChannelClosed hanya membawa channel_id, user_channel_id,
// counterparty_node_id, dan ClosureReason — TIDAK ada txid transaksi
// penutup/commitment. Karena itu `tx_penutup` selalu null dari LSP;
// mesin sewa/ELNUX menyelesaikannya lewat electrs outspend dari funding
// txo (output funding dibelanjakan commitment/closing tx).
//
// Saldo klien: `ChannelDetails.counterparty_balance_msat` (field tambahan
// fork ini di src/types.rs) — saldo non-HTLC pihak lawan sebelum fee
// commitment, diturunkan persis dari kapasitas + reserve + HTLC pending.
// `saldo_klien_nusan` = nilai itu / 1000 (lantai). Nominal akhir yang
// bisa disapu adalah output `to_remote` commitment (saldo ini dikurangi
// fee commitment bila klien pendana channel); ELNUX memverifikasi script
// + nominal dari tx-nya sendiri sebelum menandatangani sapuan.
//
// Batas jujur:
// - Channel yang sudah tertutup SEBELUM binary ini pertama jalan tidak
//   ada di registry dan tidak terdeteksi. Channel yang masih terbuka
//   saat deploy tertangkap snapshot pertama.
// - Entri tertutup disimpan tanpa batas waktu (server tidak tahu kapan
//   user selesai menyapu); ukurannya kecil (satu baris per channel).
// - Saringan per node_id persis: registry tidak membocorkan channel
//   peer lain.
// =====================================================================

#[derive(Clone, Debug, PartialEq)]
struct YatimEntry {
	user_channel_id: String,
	node_id: String,
	channel_id: String,
	funding_txid: String,
	funding_vout: u32,
	saldo_klien_nusan: u64,
	status: String, // "terbuka" | "tertutup"
	tx_penutup: Option<String>,
	updated_unix: u64,
}

impl YatimEntry {
	fn to_json(&self) -> serde_json::Value {
		serde_json::json!({
			"user_channel_id": self.user_channel_id,
			"node_id": self.node_id,
			"channel_id": self.channel_id,
			"funding_txid": self.funding_txid,
			"funding_vout": self.funding_vout,
			"saldo_klien_nusan": self.saldo_klien_nusan,
			"status": self.status,
			"tx_penutup": self.tx_penutup,
			"updated_unix": self.updated_unix,
		})
	}

	fn from_json(v: &serde_json::Value) -> Option<Self> {
		Some(YatimEntry {
			user_channel_id: v.get("user_channel_id")?.as_str()?.to_string(),
			node_id: v.get("node_id")?.as_str()?.to_lowercase(),
			channel_id: v.get("channel_id")?.as_str()?.to_string(),
			funding_txid: v.get("funding_txid")?.as_str()?.to_string(),
			funding_vout: v.get("funding_vout")?.as_u64()? as u32,
			saldo_klien_nusan: v.get("saldo_klien_nusan")?.as_u64()?,
			status: v.get("status")?.as_str()?.to_string(),
			tx_penutup: v
				.get("tx_penutup")
				.and_then(|x| x.as_str())
				.map(|s| s.to_string()),
			updated_unix: v.get("updated_unix").and_then(|x| x.as_u64()).unwrap_or(0),
		})
	}

	/// Bentuk publik untuk respons endpoint (tanpa kunci internal).
	fn to_public_json(&self) -> serde_json::Value {
		serde_json::json!({
			"channel_id": self.channel_id,
			"funding_txid": self.funding_txid,
			"funding_vout": self.funding_vout,
			"saldo_klien_nusan": self.saldo_klien_nusan,
			"status": self.status,
			"tx_penutup": self.tx_penutup,
		})
	}
}

fn yatim_now_unix() -> u64 {
	std::time::SystemTime::now()
		.duration_since(std::time::UNIX_EPOCH)
		.map(|d| d.as_secs())
		.unwrap_or(0)
}

fn yatim_entry_from_channel(ch: &ldk_node::ChannelDetails) -> Option<YatimEntry> {
	let funding = ch.funding_txo.as_ref()?;
	Some(YatimEntry {
		user_channel_id: ch.user_channel_id.0.to_string(),
		node_id: ch.counterparty_node_id.to_string(),
		channel_id: ctrl_hex(&ch.channel_id.0),
		funding_txid: funding.txid.to_string(),
		funding_vout: funding.vout,
		saldo_klien_nusan: ch.counterparty_balance_msat / 1000,
		status: "terbuka".to_string(),
		tx_penutup: None,
		updated_unix: yatim_now_unix(),
	})
}

struct YatimRegistry {
	path: std::path::PathBuf,
	entries: HashMap<String, YatimEntry>, // kunci: user_channel_id
}

impl YatimRegistry {
	fn load(path: std::path::PathBuf) -> Self {
		let mut entries = HashMap::new();
		match std::fs::read_to_string(&path) {
			Ok(text) => match serde_json::from_str::<serde_json::Value>(&text) {
				Ok(v) => {
					if let Some(arr) = v.get("entries").and_then(|x| x.as_array()) {
						for item in arr {
							if let Some(e) = YatimEntry::from_json(item) {
								entries.insert(e.user_channel_id.clone(), e);
							}
						}
					}
				},
				Err(e) => println!(
					"[lsp] PERINGATAN: registry channel yatim {:?} rusak ({}), mulai kosong",
					path, e
				),
			},
			Err(_) => {}, // belum ada = pertama jalan
		}
		YatimRegistry { path, entries }
	}

	/// Simpan atomik: tulis file sementara di direktori sama lalu rename.
	fn save(&self) {
		let mut list: Vec<serde_json::Value> =
			self.entries.values().map(|e| e.to_json()).collect();
		list.sort_by(|a, b| {
			a["funding_txid"].as_str().cmp(&b["funding_txid"].as_str())
		});
		let body = serde_json::json!({"entries": list}).to_string();
		if let Some(parent) = self.path.parent() {
			let _ = std::fs::create_dir_all(parent);
		}
		let tmp = self.path.with_extension("json.tmp");
		if let Err(e) = std::fs::write(&tmp, body)
			.and_then(|_| std::fs::rename(&tmp, &self.path))
		{
			println!("[lsp] PERINGATAN: gagal menyimpan registry channel yatim: {}", e);
		}
	}

	fn upsert_entries(&mut self, fresh: Vec<YatimEntry>) {
		let mut changed = false;
		for e in fresh {
			match self.entries.get(&e.user_channel_id) {
				Some(old)
					if old.node_id == e.node_id
						&& old.channel_id == e.channel_id
						&& old.funding_txid == e.funding_txid
						&& old.funding_vout == e.funding_vout
						&& old.saldo_klien_nusan == e.saldo_klien_nusan
						&& old.status == e.status => {},
				_ => {
					self.entries.insert(e.user_channel_id.clone(), e);
					changed = true;
				},
			}
		}
		if changed {
			self.save();
		}
	}

	fn snapshot_channels(&mut self, channels: &[ldk_node::ChannelDetails]) {
		let fresh: Vec<YatimEntry> =
			channels.iter().filter_map(yatim_entry_from_channel).collect();
		self.upsert_entries(fresh);
	}

	fn mark_closed(
		&mut self, user_channel_id: &str, channel_id: &str, counterparty: Option<&str>,
	) {
		let key = if self.entries.contains_key(user_channel_id) {
			Some(user_channel_id.to_string())
		} else {
			self.entries
				.values()
				.find(|e| e.channel_id == channel_id)
				.map(|e| e.user_channel_id.clone())
		};
		match key {
			Some(k) => {
				let e = self.entries.get_mut(&k).unwrap();
				if e.status != "tertutup" {
					e.status = "tertutup".to_string();
					e.updated_unix = yatim_now_unix();
					println!(
						"[lsp] registry channel yatim: channel {} (peer {}) ditandai tertutup, saldo klien terakhir {} nusan",
						e.channel_id, e.node_id, e.saldo_klien_nusan
					);
					self.save();
				}
			},
			None => println!(
				"[lsp] PERINGATAN: ChannelClosed untuk channel {} (peer {:?}) tidak ada di registry yatim — funding/saldo tidak diketahui, tidak dicatat",
				channel_id, counterparty
			),
		}
	}

	fn closed_for_node(&self, node_id: &str) -> Vec<YatimEntry> {
		self.entries
			.values()
			.filter(|e| e.node_id == node_id && e.status == "tertutup")
			.cloned()
			.collect()
	}
}

/// Gabung channel hidup (terbuka, data segar) + entri registry tertutup.
/// Entri tertutup yang user_channel_id-nya masih hidup tidak digandakan.
fn yatim_merge(live: Vec<YatimEntry>, closed: Vec<YatimEntry>) -> Vec<YatimEntry> {
	let live_ids: std::collections::HashSet<String> =
		live.iter().map(|e| e.user_channel_id.clone()).collect();
	let mut out = live;
	for e in closed {
		if !live_ids.contains(&e.user_channel_id) {
			out.push(e);
		}
	}
	out.sort_by(|a, b| a.funding_txid.cmp(&b.funding_txid));
	out
}

fn ctrl_channel_yatim(
	node: &std::sync::Arc<ldk_node::Node>,
	registry: &std::sync::Arc<std::sync::Mutex<YatimRegistry>>,
	node_id_hex: &str,
) -> (u16, String) {
	let node_id = node_id_hex.trim().to_lowercase();
	let peer = match ldk_node::bitcoin::secp256k1::PublicKey::from_str(&node_id) {
		Ok(pk) if node_id.len() == 66 => pk,
		_ => {
			return ctrl_err(400, "bad_node_id", "node_id harus hex 66 karakter");
		},
	};
	let channels = node.list_channels();
	let live: Vec<YatimEntry> = channels
		.iter()
		.filter(|ch| ch.counterparty_node_id == peer)
		.filter_map(yatim_entry_from_channel)
		.collect();
	let closed = {
		let mut reg = registry.lock().unwrap();
		// Segarkan registry dari keadaan hidup sebelum menjawab, supaya
		// snapshot saldo terakhir selalu mutakhir.
		reg.snapshot_channels(&channels);
		reg.closed_for_node(&node_id)
	};
	let merged = yatim_merge(live, closed);
	ctrl_json(
		200,
		serde_json::json!({
			"node_id": node_id,
			"channels": merged.iter().map(|e| e.to_public_json()).collect::<Vec<_>>(),
		}),
	)
}

// =====================================================================
// Refund on-chain: pengembalian kelebihan transfer ke alamat funding
// LSP, dari dompet on-chain LSP sendiri (float), lewat API kendali.
//
// Pengaman (rancangan refund 15 Des 2026):
// 1. Loopback + token kendali (warisan API kendali).
// 2. Mati total (403) bila LSP_REFUND_MAX_NUSAN kosong/tidak valid/nol;
//    nominal di atas batas ditolak. Token bocor != kunci menguras float.
// 3. `reference` wajib dan IDEMPOTEN persisten di
//    `<storage>/refund_onchain.json`: niat refund dicatat + disimpan
//    atomik SEBELUM broadcast; reference yang sudah bertxid
//    mengembalikan txid lama tanpa kirim ulang; reference tercatat
//    tanpa txid (crash di tengah / broadcast gagal) ditolak 409 untuk
//    diperiksa manual — tidak pernah kirim ulang membabi buta.
//    Registry rusak saat load = endpoint menolak kirim (fail-closed).
// 4. Tanpa `confirm: true` hanya validasi (dry-run): alamat per
//    network, nominal vs batas, saldo spendable; tidak ada tx, tidak
//    ada catatan registry.
// 5. Nominal penerima tepat; fee tx ditanggung float LSP di luar
//    nominal (cadangan anchor tidak terpakai — jaminan
//    `send_to_address` ExactRetainingReserve). Tarif fee eksplisit
//    opsional `fee_rate_sat_per_kwu` dicatat di registry + respons;
//    tanpa itu estimator node (dengan fallback feerate) yang dipakai.
// 6. Log operator mencatat reference/alamat/nominal/txid, tanpa token.
// =====================================================================

#[derive(Clone)]
struct RefundEntry {
	reference: String,
	address: String,
	amount_nusan: u64,
	txid: Option<String>,
	fee_rate_sat_per_kwu: Option<u64>,
	updated_unix: u64,
}

impl RefundEntry {
	fn to_json(&self) -> serde_json::Value {
		serde_json::json!({
			"reference": self.reference,
			"address": self.address,
			"amount_nusan": self.amount_nusan,
			"txid": self.txid,
			"fee_rate_sat_per_kwu": self.fee_rate_sat_per_kwu,
			"updated_unix": self.updated_unix,
		})
	}

	fn from_json(v: &serde_json::Value) -> Option<Self> {
		Some(RefundEntry {
			reference: v.get("reference")?.as_str()?.to_string(),
			address: v.get("address")?.as_str()?.to_string(),
			amount_nusan: v.get("amount_nusan")?.as_u64()?,
			txid: v.get("txid").and_then(|x| x.as_str()).map(|x| x.to_string()),
			fee_rate_sat_per_kwu: v.get("fee_rate_sat_per_kwu").and_then(|x| x.as_u64()),
			updated_unix: v.get("updated_unix").and_then(|x| x.as_u64()).unwrap_or(0),
		})
	}
}

struct RefundRegistry {
	path: std::path::PathBuf,
	entries: HashMap<String, RefundEntry>, // kunci: reference
	corrupt: bool,
}

impl RefundRegistry {
	fn load(path: std::path::PathBuf) -> Self {
		let mut entries = HashMap::new();
		let mut corrupt = false;
		match std::fs::read_to_string(&path) {
			Ok(text) => match serde_json::from_str::<serde_json::Value>(&text) {
				Ok(v) => {
					if let Some(arr) = v.get("entries").and_then(|x| x.as_array()) {
						for item in arr {
							match RefundEntry::from_json(item) {
								Some(e) => {
									entries.insert(e.reference.clone(), e);
								},
								None => corrupt = true,
							}
						}
					} else {
						corrupt = true;
					}
				},
				Err(e) => {
					println!(
						"[lsp] PERINGATAN: registry refund {:?} rusak ({}), endpoint refund menolak kirim",
						path, e
					);
					corrupt = true;
				},
			},
			Err(_) => {}, // belum ada = pertama jalan
		}
		RefundRegistry { path, entries, corrupt }
	}

	/// Simpan atomik; Err = pemanggil WAJIB membatalkan kirim.
	fn save(&self) -> std::io::Result<()> {
		let mut list: Vec<serde_json::Value> =
			self.entries.values().map(|e| e.to_json()).collect();
		list.sort_by(|a, b| a["reference"].as_str().cmp(&b["reference"].as_str()));
		let body = serde_json::json!({ "entries": list }).to_string();
		if let Some(parent) = self.path.parent() {
			std::fs::create_dir_all(parent)?;
		}
		let tmp = self.path.with_extension("json.tmp");
		std::fs::write(&tmp, body)?;
		std::fs::rename(&tmp, &self.path)
	}
}

/// Parse batas refund dari env: hanya bilangan bulat > 0 yang sah.
fn refund_parse_max(raw: Option<&str>) -> Option<u64> {
	match raw.map(|s| s.trim().parse::<u64>()) {
		Some(Ok(v)) if v > 0 => Some(v),
		_ => None,
	}
}

/// Validasi murni refund (tanpa node): batas, nominal, reference, alamat
/// per network. Mengembalikan alamat terparse atau (status, kode, pesan).
fn refund_validate(
	max_nusan: Option<u64>, amount_nusan: u64, reference: &str, address_str: &str,
	network: Network,
) -> Result<ldk_node::bitcoin::Address, (u16, &'static str, String)> {
	let max = match max_nusan {
		Some(m) => m,
		None => {
			return Err((
				403,
				"refund_disabled",
				"endpoint refund nonaktif: LSP_REFUND_MAX_NUSAN tidak diisi/tidak valid"
					.to_string(),
			))
		},
	};
	if reference.trim().is_empty() || reference.len() > 256 {
		return Err((
			400,
			"bad_reference",
			"reference wajib diisi (maks 256 karakter), mis. txid transfer masuk".to_string(),
		));
	}
	if amount_nusan == 0 {
		return Err((400, "bad_amount", "amount_nusan wajib > 0".to_string()));
	}
	if amount_nusan > max {
		return Err((
			400,
			"amount_over_max",
			format!(
				"amount_nusan {} di atas batas maksimum refund {} nusan",
				amount_nusan, max
			),
		));
	}
	let unchecked: ldk_node::bitcoin::Address<ldk_node::bitcoin::address::NetworkUnchecked> =
		match address_str.trim().parse() {
			Ok(a) => a,
			Err(e) => {
				return Err((400, "bad_address", format!("alamat tidak valid: {}", e)));
			},
		};
	match unchecked.require_network(network) {
		Ok(a) => Ok(a),
		Err(e) => Err((
			400,
			"wrong_network_address",
			format!("alamat bukan untuk network node ini: {}", e),
		)),
	}
}

fn ctrl_refund_onchain(
	node: &std::sync::Arc<ldk_node::Node>, state: &CtrlState, body: &[u8],
) -> (u16, String) {
	let v = match ctrl_parse_body(body) {
		Ok(v) => v,
		Err(e) => return e,
	};
	let address_str = v.get("address").and_then(|x| x.as_str()).unwrap_or("");
	let amount_nusan = v.get("amount_nusan").and_then(|x| x.as_u64()).unwrap_or(0);
	let reference = v.get("reference").and_then(|x| x.as_str()).unwrap_or("");
	let confirm = v.get("confirm").and_then(|x| x.as_bool()).unwrap_or(false);
	let fee_rate_sat_per_kwu = v.get("fee_rate_sat_per_kwu").and_then(|x| x.as_u64());
	if let Some(fr) = fee_rate_sat_per_kwu {
		if fr == 0 {
			return ctrl_err(400, "bad_fee_rate", "fee_rate_sat_per_kwu wajib > 0 bila diisi");
		}
	}
	let address = match refund_validate(
		state.refund_max_nusan,
		amount_nusan,
		reference,
		address_str,
		state.network,
	) {
		Ok(a) => a,
		Err((status, code, msg)) => return ctrl_err(status, code, &msg),
	};
	let spendable = node.list_balances().spendable_onchain_balance_sats;

	// Kunci registry selama seluruh keputusan + kirim: refund bersamaan
	// dengan reference sama tidak bisa lolos dua-duanya.
	let mut reg = state.refund.lock().unwrap();
	if reg.corrupt {
		return ctrl_err(
			500,
			"refund_registry_corrupt",
			"registry refund rusak; periksa file refund_onchain.json manual sebelum refund apa pun",
		);
	}
	if let Some(old) = reg.entries.get(reference) {
		return match &old.txid {
			Some(txid) => ctrl_json(
				200,
				serde_json::json!({
					"ok": true,
					"already_refunded": true,
					"txid": txid,
					"address": old.address,
					"amount_nusan": old.amount_nusan,
					"reference": old.reference,
				}),
			),
			None => ctrl_err(
				409,
				"refund_pending_manual_check",
				"reference ini tercatat tanpa txid (broadcast sebelumnya gagal/terputus); periksa manual, tidak dikirim ulang otomatis",
			),
		};
	}
	if spendable <= amount_nusan {
		return ctrl_err(
			400,
			"insufficient_spendable",
			&format!(
				"saldo spendable {} nusan tidak cukup untuk refund {} nusan + fee (cadangan anchor tidak boleh terpakai)",
				spendable, amount_nusan
			),
		);
	}
	if !confirm {
		return ctrl_json(
			200,
			serde_json::json!({
				"ok": true,
				"dry_run": true,
				"address": address.to_string(),
				"amount_nusan": amount_nusan,
				"reference": reference,
				"spendable_onchain_balance_sats": spendable,
				"fee_rate_sat_per_kwu": fee_rate_sat_per_kwu,
				"fee_paid_by": "lsp_float",
				"note": "validasi saja, tidak ada tx; kirim ulang dengan confirm:true untuk broadcast",
			}),
		);
	}

	// Catat niat + simpan SEBELUM broadcast (idempoten selamat crash).
	let entry = RefundEntry {
		reference: reference.to_string(),
		address: address.to_string(),
		amount_nusan,
		txid: None,
		fee_rate_sat_per_kwu,
		updated_unix: yatim_now_unix(),
	};
	reg.entries.insert(reference.to_string(), entry);
	if let Err(e) = reg.save() {
		reg.entries.remove(reference);
		return ctrl_err(
			500,
			"refund_registry_save_failed",
			&format!("gagal menyimpan registry refund, kirim dibatalkan: {}", e),
		);
	}
	let fee_rate = fee_rate_sat_per_kwu.map(ldk_node::bitcoin::FeeRate::from_sat_per_kwu);
	match node.onchain_payment().send_to_address(&address, amount_nusan, fee_rate) {
		Ok(txid) => {
			let txid_str = txid.to_string();
			if let Some(e) = reg.entries.get_mut(reference) {
				e.txid = Some(txid_str.clone());
				e.updated_unix = yatim_now_unix();
			}
			if let Err(e) = reg.save() {
				// Tx sudah disiarkan; catatan niat di disk tetap ada
				// (tanpa txid) sehingga retry ditolak 409, bukan ganda.
				println!(
					"[lsp] PERINGATAN: refund {} txid {} disiarkan tapi simpan registry gagal: {}",
					reference, txid_str, e
				);
			}
			println!(
				"[lsp] refund on-chain terkirim: reference={} alamat={} nominal={} nusan fee_rate_sat_per_kwu={:?} txid={}",
				reference, address, amount_nusan, fee_rate_sat_per_kwu, txid_str
			);
			ctrl_json(
				200,
				serde_json::json!({
					"ok": true,
					"already_refunded": false,
					"txid": txid_str,
					"address": address.to_string(),
					"amount_nusan": amount_nusan,
					"reference": reference,
					"fee_rate_sat_per_kwu": fee_rate_sat_per_kwu,
					"fee_paid_by": "lsp_float",
				}),
			)
		},
		Err(e) => {
			// Catatan niat SENGAJA dipertahankan: broadcast bisa saja
			// sebenarnya sampai jaringan; operator memeriksa manual
			// lalu menghapus entri bila memang tidak ada tx.
			println!(
				"[lsp] refund on-chain GAGAL broadcast: reference={} alamat={} nominal={} nusan error={:?}",
				reference, address, amount_nusan, e
			);
			ctrl_err(
				500,
				"refund_broadcast_failed",
				&format!(
					"broadcast refund gagal: {:?}; reference tercatat untuk pemeriksaan manual, tidak dikirim ulang otomatis",
					e
				),
			)
		},
	}
}

#[cfg(test)]
mod ctrl_tests {
	use super::*;

	#[test]
	fn hex32_roundtrip_dan_tolak_input_buruk() {
		let bytes = [0xabu8; 32];
		let hex = ctrl_hex(&bytes);
		assert_eq!(hex.len(), 64);
		assert_eq!(ctrl_parse_hex32(&hex), Some(bytes));
		assert_eq!(ctrl_parse_hex32(&hex.to_uppercase()), Some(bytes));
		assert!(ctrl_parse_hex32("ab").is_none());
		assert!(ctrl_parse_hex32(&"zz".repeat(32)).is_none());
		assert!(ctrl_parse_hex32("").is_none());
	}

	#[test]
	fn listen_addr_hanya_loopback() {
		assert!(ctrl_listen_addr("127.0.0.1:19738").is_some());
		assert!(ctrl_listen_addr("[::1]:19738").is_some());
		assert!(ctrl_listen_addr("0.0.0.0:19738").is_none());
		assert!(ctrl_listen_addr("163.245.193.102:19738").is_none());
		assert!(ctrl_listen_addr("localhost:19738").is_none());
		assert!(ctrl_listen_addr("bukan-alamat").is_none());
	}

	// Pagar ruang terima buyer: min JIT 1.000 nusan, plafon 10.000 NUX.
	const JIT_MIN: u64 = LSP_JIT_MIN_PAYMENT_MSAT;
	const JIT_CAP: u64 = LSP_JIT_MAX_PAYMENT_MSAT;

	#[test]
	fn check_receive_channel_penuh_dan_lapang_pakai_terbesar() {
		// Satu channel penuh (ruang 0), satu lapang: yang menentukan
		// channel usable terbesar, bukan gabungan dan bukan yang penuh.
		let channels = [(true, 0), (true, 400_000_000)];
		let v = check_receive_logic(&channels, 350_000_000, JIT_MIN, JIT_CAP);
		assert!(v.can_receive);
		assert_eq!(v.path, "channel");
		assert_eq!(v.largest_usable_outbound_msat, 400_000_000);
		assert_eq!(v.usable_channel_count, 2);
		assert_eq!(v.channel_count, 2);
		// Gabungan dua channel cukup tapi tak satu pun cukup sendiri:
		// HTLC utuh tidak bisa dipecah ke dua channel -> jalur JIT.
		let channels = [(true, 200_000_000), (true, 200_000_000)];
		let v = check_receive_logic(&channels, 350_000_000, JIT_MIN, JIT_CAP);
		assert_eq!(v.path, "jit");
		assert_eq!(v.largest_usable_outbound_msat, 200_000_000);
	}

	#[test]
	fn check_receive_semua_penuh_jit_atau_tidak_bisa() {
		// Kasus trade 350: channel penuh modal sendiri, ruang nol.
		let channels = [(true, 0)];
		let v = check_receive_logic(&channels, 350_000_000, JIT_MIN, JIT_CAP);
		assert!(v.can_receive);
		assert_eq!(v.path, "jit");
		assert_eq!(v.largest_usable_outbound_msat, 0);
		// Di atas plafon JIT: tidak bisa, walau channel ada.
		let v = check_receive_logic(&channels, JIT_CAP + 1, JIT_MIN, JIT_CAP);
		assert!(!v.can_receive);
		assert_eq!(v.path, "tidak_bisa");
		// Di bawah minimum JIT dan ruang kurang: tidak bisa.
		let v = check_receive_logic(&channels, JIT_MIN - 1, JIT_MIN, JIT_CAP);
		assert!(!v.can_receive);
		assert_eq!(v.path, "tidak_bisa");
		// Channel lapang tapi tidak usable (peer offline) tidak dihitung.
		let channels = [(false, 400_000_000)];
		let v = check_receive_logic(&channels, 350_000_000, JIT_MIN, JIT_CAP);
		assert_eq!(v.path, "jit");
		assert_eq!(v.largest_usable_outbound_msat, 0);
		assert_eq!(v.usable_channel_count, 0);
		assert_eq!(v.channel_count, 1);
	}

	#[test]
	fn check_receive_node_tak_dikenal_jit_dalam_plafon() {
		// Belum ada channel sama sekali: JIT mungkin selama nominal
		// dalam [min, plafon] JIT.
		let v = check_receive_logic(&[], 350_000_000, JIT_MIN, JIT_CAP);
		assert!(v.can_receive);
		assert_eq!(v.path, "jit");
		assert_eq!(v.largest_usable_outbound_msat, 0);
		assert_eq!(v.channel_count, 0);
		let v = check_receive_logic(&[], JIT_CAP, JIT_MIN, JIT_CAP);
		assert_eq!(v.path, "jit");
		let v = check_receive_logic(&[], JIT_CAP + 1, JIT_MIN, JIT_CAP);
		assert!(!v.can_receive);
		assert_eq!(v.path, "tidak_bisa");
		// Pas sebesar ruang terima: cukup lewat channel.
		let v = check_receive_logic(&[(true, 350_000_000)], 350_000_000, JIT_MIN, JIT_CAP);
		assert_eq!(v.path, "channel");
	}

	fn yatim_entry(ucid: &str, node: &str, saldo: u64) -> YatimEntry {
		YatimEntry {
			user_channel_id: ucid.to_string(),
			node_id: node.to_string(),
			channel_id: format!("{:064x}", ucid.parse::<u64>().unwrap_or(1)),
			funding_txid: format!("{:064x}", ucid.parse::<u64>().unwrap_or(1) + 100),
			funding_vout: 0,
			saldo_klien_nusan: saldo,
			status: "terbuka".to_string(),
			tx_penutup: None,
			updated_unix: 1,
		}
	}

	#[test]
	fn yatim_registry_snapshot_tutup_dan_saring_peer() {
		let dir = std::env::temp_dir()
			.join(format!("yatim-test-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		let path = dir.join("channel_yatim.json");
		let node_a = "02".to_string() + &"aa".repeat(32);
		let node_b = "03".to_string() + &"bb".repeat(32);
		{
			let mut reg = YatimRegistry::load(path.clone());
			reg.upsert_entries(vec![
				yatim_entry("1", &node_a, 4_750_000),
				yatim_entry("2", &node_b, 100_000),
			]);
			// Saldo berubah -> snapshot berikutnya memperbarui.
			reg.upsert_entries(vec![yatim_entry("1", &node_a, 4_700_000)]);
			reg.mark_closed("1", "tidak-pakai", Some(&node_a));
			// Channel tak dikenal: tidak dicatat, tidak panik.
			reg.mark_closed("999", "ff", None);
			let closed_a = reg.closed_for_node(&node_a);
			assert_eq!(closed_a.len(), 1);
			assert_eq!(closed_a[0].saldo_klien_nusan, 4_700_000);
			assert_eq!(closed_a[0].status, "tertutup");
			assert!(reg.closed_for_node(&node_b).is_empty());
		}
		// Selamat restart: muat ulang dari disk.
		let reg = YatimRegistry::load(path.clone());
		assert_eq!(reg.entries.len(), 2);
		assert_eq!(reg.closed_for_node(&node_a).len(), 1);
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[test]
	fn yatim_merge_tidak_menggandakan_yang_hidup() {
		let node = "02".to_string() + &"aa".repeat(32);
		let live = vec![yatim_entry("1", &node, 500)];
		let mut closed_dup = yatim_entry("1", &node, 500);
		closed_dup.status = "tertutup".to_string();
		let mut closed_other = yatim_entry("2", &node, 700);
		closed_other.status = "tertutup".to_string();
		let merged = yatim_merge(live, vec![closed_dup, closed_other]);
		assert_eq!(merged.len(), 2);
		assert_eq!(merged[0].status, "terbuka");
		assert_eq!(merged[1].status, "tertutup");
		// Bentuk publik tidak membawa kunci internal.
		let pub_json = merged[0].to_public_json();
		assert!(pub_json.get("user_channel_id").is_none());
		assert_eq!(pub_json["saldo_klien_nusan"], 500);
		assert!(pub_json["tx_penutup"].is_null());
	}

	#[test]
	fn error_json_punya_kode() {
		let (status, body) = ctrl_err(409, "peer_not_connected", "uji");
		assert_eq!(status, 409);
		let v: serde_json::Value = serde_json::from_str(&body).unwrap();
		assert_eq!(v["error"], "peer_not_connected");
		assert_eq!(v["ok"], false);
	}
	#[test]
	fn refund_parse_max_hanya_positif() {
		assert_eq!(refund_parse_max(Some("175000010000")), Some(175_000_010_000));
		assert_eq!(refund_parse_max(Some(" 100 ")), Some(100));
		assert_eq!(refund_parse_max(None), None);
		assert_eq!(refund_parse_max(Some("")), None);
		assert_eq!(refund_parse_max(Some("0")), None);
		assert_eq!(refund_parse_max(Some("-5")), None);
		assert_eq!(refund_parse_max(Some("abc")), None);
	}

	#[test]
	fn refund_validate_pengaman() {
		// Alamat mainnet anggota (checksum terverifikasi 15 Des 2026).
		let addr = "nu1qfg7kqay52nt5j4m9we9m653hn6h0rk2uw8c93l";
		// Tanpa batas env: mati total.
		let e = refund_validate(None, 1000, "ref-1", addr, Network::Nusacoin).unwrap_err();
		assert_eq!(e.0, 403);
		assert_eq!(e.1, "refund_disabled");
		// Di atas batas ditolak; tepat di batas lolos.
		let e = refund_validate(Some(1000), 1001, "ref-1", addr, Network::Nusacoin).unwrap_err();
		assert_eq!(e.1, "amount_over_max");
		assert!(refund_validate(Some(1000), 1000, "ref-1", addr, Network::Nusacoin).is_ok());
		// Nominal nol + reference kosong ditolak.
		assert_eq!(
			refund_validate(Some(1000), 0, "ref-1", addr, Network::Nusacoin).unwrap_err().1,
			"bad_amount"
		);
		assert_eq!(
			refund_validate(Some(1000), 10, " ", addr, Network::Nusacoin).unwrap_err().1,
			"bad_reference"
		);
		// Alamat mainnet di node testnet ditolak; alamat rusak ditolak.
		assert_eq!(
			refund_validate(Some(1000), 10, "ref-1", addr, Network::NusacoinTestnet)
				.unwrap_err()
				.1,
			"wrong_network_address"
		);
		assert_eq!(
			refund_validate(Some(1000), 10, "ref-1", "nu1qrusak", Network::Nusacoin)
				.unwrap_err()
				.1,
			"bad_address"
		);
	}

	#[test]
	fn refund_registry_idempoten_persisten() {
		let dir = std::env::temp_dir()
			.join(format!("refund-test-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		let path = dir.join("refund_onchain.json");
		{
			let mut reg = RefundRegistry::load(path.clone());
			assert!(!reg.corrupt);
			reg.entries.insert(
				"txid-masuk-1".to_string(),
				RefundEntry {
					reference: "txid-masuk-1".to_string(),
					address: "nu1qfg7kqay52nt5j4m9we9m653hn6h0rk2uw8c93l".to_string(),
					amount_nusan: 175_000_010_000,
					txid: Some("ab".repeat(32)),
					fee_rate_sat_per_kwu: None,
					updated_unix: 1,
				},
			);
			reg.save().unwrap();
		}
		let reg = RefundRegistry::load(path.clone());
		assert!(!reg.corrupt);
		let e = reg.entries.get("txid-masuk-1").unwrap();
		assert_eq!(e.amount_nusan, 175_000_010_000);
		assert_eq!(e.txid.as_deref(), Some("ab".repeat(32).as_str()));
		// Registry rusak = fail-closed.
		std::fs::write(&path, "{bukan json").unwrap();
		assert!(RefundRegistry::load(path.clone()).corrupt);
		let _ = std::fs::remove_dir_all(&dir);
	}
}
