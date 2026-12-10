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
		min_payment_size_msat: 1_000_000, // 1.000 nusan
		max_payment_size_msat: 5_000_000_000, // 5.000.000 nusan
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
	builder.set_storage_dir_path(storage);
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
					std::thread::spawn(move || ctrl_serve(ctrl_node, addr, token));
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
	loop {
		tick += 1;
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

fn ctrl_route(
	node: &std::sync::Arc<ldk_node::Node>, method: &str, path: &str, body: &[u8],
) -> (u16, String) {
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
				std::thread::spawn(move || ctrl_handle_conn(s, n, t));
			},
			Err(e) => println!("[lsp] API kendali accept gagal: {:?}", e),
		}
	}
}

fn ctrl_handle_conn(
	mut stream: std::net::TcpStream, node: std::sync::Arc<ldk_node::Node>, token: String,
) {
	use std::io::Write;
	let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
	let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
	let (status, body) = ctrl_handle_conn_inner(&mut stream, &node, &token)
		.unwrap_or_else(|| ctrl_err(400, "bad_request", "request HTTP tidak valid"));
	let reason = match status {
		200 => "OK",
		400 => "Bad Request",
		401 => "Unauthorized",
		402 => "Payment Required",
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
	Some(ctrl_route(node, method, path, &body))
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

	#[test]
	fn error_json_punya_kode() {
		let (status, body) = ctrl_err(409, "peer_not_connected", "uji");
		assert_eq!(status, 409);
		let v: serde_json::Value = serde_json::from_str(&body).unwrap();
		assert_eq!(v["error"], "peer_not_connected");
		assert_eq!(v["ok"], false);
	}
}
