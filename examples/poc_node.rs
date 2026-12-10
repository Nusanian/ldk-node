//! Lab harness node for the HTLC-hold regtest proof (Fase 1).
//!
//! Test tool only — NOT shipped to production. The LSP under test is
//! `examples/lsp_server.rs`; this binary plays receiver (R), sender (S)
//! and JIT client (C) against it on a regtest chain.
//!
//! Roles: receiver (R) and sender (S); the LSP is `examples/lsp_server.rs`.
//! All three nodes run NusacoinTestnet config against the regtest chain
//! (same genesis) with the bitcoind-RPC chain source.
//!
//! Env vars:
//!   POC_STORAGE       - data dir (required)
//!   POC_SEED_PATH     - 64-byte entropy seed file (required for stable node id
//!                       across restarts; generate with `head -c 64 /dev/urandom`)
//!   POC_LISTEN        - P2P listen addr, default "127.0.0.1:19741"
//!   POC_ALIAS         - node alias, default "poc-node"
//!   POC_BITCOIND_RPC  - host:port, default "127.0.0.1:18443"
//!   POC_BITCOIND_USER - default "labuser"
//!   POC_BITCOIND_PASS - default "labpass-regtest-only"
//!   POC_PEERS         - comma list "nodeid@host:port" to connect on `serve`
//!   POC_STOP_FILE     - stop `serve` when this file appears (default: run forever)
//!   POC_LSPS2_LSP     - "nodeid@host:port" of the LSP for JIT client mode
//!   POC_LSPS2_TOKEN   - LSPS2 client token (default "")
//!
//! Commands:
//!   address                                   - print funding address, exit
//!   node-id                                   - print node id, exit
//!   serve                                     - start, connect POC_PEERS, run
//!   receive-plain --amount-msats N [--expiry SECS] [--desc TEXT]
//!                                               - start, print INVOICE (biasa), stop
//!   receive --amount-msats N --hold-scid S --hold-lsp NODEID
//!           [--cltv-delta D] [--expiry SECS] [--desc TEXT]
//!                                               - start, print INVOICE, stop
//!   jit-invoice --amount-msats N [--expiry SECS]
//!                                               - start (LSPS2 client), print
//!                                                 INVOICE (JIT), stop
//!   pay --invoice BOLT11 [--timeout-secs N]    - start, pay, wait for outcome
//!   open-channel --node-id HEX --addr HOST:PORT --amount-sats N
//!           [--push-msat N]                   - start, open, wait, stop
//!   list-channels | list-peers | list-payments | balances
//!                                               - start, print, stop

use ldk_node::bitcoin::secp256k1::PublicKey;
use ldk_node::bitcoin::Network;
use ldk_node::lightning::ln::msgs::SocketAddress;
use ldk_node::lightning_invoice::{Bolt11Invoice, Bolt11InvoiceDescription, Description};
use ldk_node::Builder;
use std::str::FromStr;
use std::time::{Duration, Instant};

fn env(name: &str, default: &str) -> String {
	std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn parse_peer(s: &str) -> (PublicKey, SocketAddress) {
	let (id, addr) = s.split_once('@').expect("peer must be nodeid@host:port");
	(
		PublicKey::from_str(id).expect("peer node id hex"),
		SocketAddress::from_str(addr).expect("peer host:port"),
	)
}

fn build_node() -> ldk_node::Node {
	let storage = env("POC_STORAGE", "");
	assert!(!storage.is_empty(), "POC_STORAGE wajib diisi");
	let seed_path = env("POC_SEED_PATH", "");
	assert!(!seed_path.is_empty(), "POC_SEED_PATH wajib diisi (seed 64 byte)");
	let listen = env("POC_LISTEN", "127.0.0.1:19741");
	let alias = env("POC_ALIAS", "poc-node");
	let (rpc_host, rpc_port) = env("POC_BITCOIND_RPC", "127.0.0.1:18443")
		.rsplit_once(':')
		.map(|(h, p)| (h.to_string(), p.parse::<u16>().expect("POC_BITCOIND_RPC port")))
		.expect("POC_BITCOIND_RPC harus host:port");
	let rpc_user = env("POC_BITCOIND_USER", "labuser");
	let rpc_pass = env("POC_BITCOIND_PASS", "labpass-regtest-only");

	let mut builder = Builder::new();
	builder.set_network(Network::NusacoinTestnet);
	builder.set_chain_source_bitcoind_rpc(rpc_host, rpc_port, rpc_user, rpc_pass);
	builder.set_storage_dir_path(storage);
	builder.set_entropy_seed_path(seed_path);
	builder
		.set_listening_addresses(vec![SocketAddress::from_str(&listen).expect("POC_LISTEN")])
		.expect("set_listening_addresses");
	builder.set_node_alias(alias).expect("set_node_alias");
	if let Ok(lsp) = std::env::var("POC_LSPS2_LSP") {
		let (lsp_id, lsp_addr) = parse_peer(&lsp);
		let token = std::env::var("POC_LSPS2_TOKEN").ok().filter(|t| !t.is_empty());
		println!("[poc] LSPS2 client -> LSP {} @ {}", lsp_id, lsp_addr);
		builder.set_liquidity_source_lsps2(lsp_id, lsp_addr, token);
	}
	let node = builder.build().expect("build node");
	node
}

// Fase 1: sinkronisasi wallet on-chain secara blocking. Tanpa ini,
// perintah one-shot (hidup ~detik) membaca saldo sebelum BDK selesai
// memindai 325 blok via bitcoind RPC (LSP yang jalan terus-menerus tidak
// kena masalah ini karena background processor menyinkron berkala).
fn wait_synced(node: &ldk_node::Node) {
	match node.sync_wallets() {
		Ok(()) => println!("[poc] wallets synced"),
		Err(e) => println!("[poc] sync_wallets gagal (lanjut apa adanya): {:?}", e),
	}
}

fn connect_peers(node: &ldk_node::Node) {
	let peers = env("POC_PEERS", "");
	if peers.is_empty() {
		return;
	}
	for p in peers.split(',') {
		let p = p.trim();
		if p.is_empty() {
			continue;
		}
		let (id, addr) = parse_peer(p);
		for attempt in 1..=10 {
			match node.connect(id, addr.clone(), true) {
				Ok(()) => {
					println!("[poc] connected to {} @ {}", id, addr);
					break;
				},
				Err(e) => {
					if attempt == 10 {
						println!("[poc] connect to {} FAILED after 10 tries: {:?}", id, e);
					} else {
						std::thread::sleep(Duration::from_secs(2));
					}
				},
			}
		}
	}
}

fn arg(args: &[String], name: &str, default: &str) -> String {
	for (i, a) in args.iter().enumerate() {
		if a == name {
			return args.get(i + 1).cloned().unwrap_or_else(|| default.to_string());
		}
		if let Some(v) = a.strip_prefix(&format!("{}=", name)) {
			return v.to_string();
		}
	}
	default.to_string()
}

fn main() {
	let args: Vec<String> = std::env::args().collect();
	let cmd = args.get(1).map(|s| s.as_str()).unwrap_or("serve");
	match cmd {
		"address" => {
			let node = build_node();
			let addr = node.onchain_payment().new_address().expect("new_address");
			println!("ADDRESS: {}", addr);
		},
		"node-id" => {
			let node = build_node();
			println!("NODE_ID: {}", node.node_id());
		},
		"serve" => {
			let node = build_node();
			node.start().expect("start");
			println!("[poc] started node_id={}", node.node_id());
			connect_peers(&node);
			let stop_file = env("POC_STOP_FILE", "");
			loop {
				if !stop_file.is_empty() && std::path::Path::new(&stop_file).exists() {
					println!("[poc] stop file seen, stopping");
					break;
				}
				if let Some(event) = node.next_event() {
					println!("[poc] event: {:?}", event);
					node.event_handled().ok();
				} else {
					std::thread::sleep(Duration::from_millis(200));
				}
			}
			node.stop().ok();
		},
		"receive-plain" => {
			// Lab: invoice BIASA (tanpa hold-SCID) — untuk membuktikan jalur
			// forward normal tetap hijau berdampingan dengan penahan.
			// Route hint dibuat otomatis dari channel nyata (SCID + fee asli).
			let amount_msat: u64 =
				arg(&args, "--amount-msats", "0").parse().expect("--amount-msats");
			let expiry_secs: u32 =
				arg(&args, "--expiry", "86400").parse().expect("--expiry");
			let desc = arg(&args, "--desc", "lab-plain");
			assert!(amount_msat > 0, "amount wajib");
			let node = build_node();
			node.start().expect("start");
			wait_synced(&node);
			std::thread::sleep(Duration::from_secs(3));
			let description = Bolt11InvoiceDescription::Direct(
				Description::new(desc).expect("description"),
			);
			let invoice = node
				.bolt11_payment()
				.receive(amount_msat, &description, expiry_secs)
				.expect("receive");
			println!("INVOICE: {}", invoice);
			node.stop().ok();
		},
		"receive" => {
			let amount_msat: u64 =
				arg(&args, "--amount-msats", "0").parse().expect("--amount-msats");
			let hold_scid: u64 = arg(&args, "--hold-scid", "0").parse().expect("--hold-scid");
			let hold_lsp = PublicKey::from_str(&arg(&args, "--hold-lsp", ""))
				.expect("--hold-lsp node id hex");
			let cltv_delta: u16 =
				arg(&args, "--cltv-delta", "144").parse().expect("--cltv-delta");
			let expiry_secs: u32 =
				arg(&args, "--expiry", "86400").parse().expect("--expiry");
			// Lab: hint fee HARUS sama dengan fee channel nyata
			// (L->R: base 1000 msat) — kalau 0, forward normal gagal
			// FeeInsufficient di LSP. Invoice hold/JIT tetap 0/0 (intercept
			// tidak memeriksa fee).
			let fee_base_msat: u32 =
				arg(&args, "--fee-base-msats", "0").parse().expect("--fee-base-msats");
			let fee_prop: u32 = arg(&args, "--fee-prop-millionths", "0")
				.parse()
				.expect("--fee-prop-millionths");
			let desc = arg(&args, "--desc", "poc-hold");
			assert!(amount_msat > 0 && hold_scid > 0, "amount + hold-scid wajib");
			let node = build_node();
			node.start().expect("start");
			wait_synced(&node);
			std::thread::sleep(Duration::from_secs(3));
			let description = Bolt11InvoiceDescription::Direct(
				Description::new(desc).expect("description"),
			);
			let invoice = node
				.bolt11_payment()
				.receive_via_hold_scid(
					amount_msat,
					&description,
					expiry_secs,
					hold_scid,
					hold_lsp,
					cltv_delta,
					lightning_invoice::RoutingFees {
						base_msat: fee_base_msat,
						proportional_millionths: fee_prop,
					},
				)
				.expect("receive_via_hold_scid");
			println!("INVOICE: {}", invoice);
			println!("[poc] hold_scid={} cltv_delta={} expiry_secs={}", hold_scid, cltv_delta, expiry_secs);
			node.stop().ok();
		},
		"jit-invoice" => {
			let amount_msat: u64 =
				arg(&args, "--amount-msats", "0").parse().expect("--amount-msats");
			let expiry_secs: u32 =
				arg(&args, "--expiry", "86400").parse().expect("--expiry");
			assert!(amount_msat > 0, "amount wajib");
			assert!(
				std::env::var("POC_LSPS2_LSP").is_ok(),
				"jit-invoice butuh POC_LSPS2_LSP"
			);
			let node = build_node();
			node.start().expect("start");
			wait_synced(&node);
			connect_peers(&node);
			std::thread::sleep(Duration::from_secs(3));
			let description = Bolt11InvoiceDescription::Direct(
				Description::new("poc-jit".to_string()).expect("description"),
			);
			// Lab: invoice JIT ASLI via LSPS2 — LSP membuka channel
			// just-in-time saat dibayar. (Sebelumnya perintah ini memanggil
			// receive() biasa; itu bukan JIT.)
			let invoice = node
				.bolt11_payment()
				.receive_via_jit_channel(amount_msat, &description, expiry_secs, None)
				.expect("jit receive");
			println!("INVOICE: {}", invoice);
			node.stop().ok();
		},
		"pay" => {
			let invoice_str = arg(&args, "--invoice", "");
			assert!(!invoice_str.is_empty(), "--invoice wajib");
			let timeout_secs: u64 =
				arg(&args, "--timeout-secs", "300").parse().expect("--timeout-secs");
			let invoice: Bolt11Invoice =
				invoice_str.parse().expect("invoice BOLT11 tidak valid");
			let node = build_node();
			node.start().expect("start");
			wait_synced(&node);
			connect_peers(&node);
			std::thread::sleep(Duration::from_secs(3));
			// Tunggu sampai ada channel usable (ChannelReady sudah dipertukarkan)
			// SEBELUM send — kalau tidak, router mengembalikan RouteNotFound
			// karena belum ada jalur keluar yang dianggap bisa dipakai.
			let usable_deadline = Instant::now() + Duration::from_secs(120);
			loop {
				if node.list_channels().iter().any(|c| c.is_usable) {
					println!("[poc] channel usable, lanjut kirim");
					break;
				}
				if Instant::now() > usable_deadline {
					println!("PAY_RESULT: FAILED: no usable channel after 120s");
					node.stop().ok();
					std::process::exit(1);
				}
				std::thread::sleep(Duration::from_secs(2));
			}
			let payment_id = node.bolt11_payment().send(&invoice, None).expect("send");
			println!("[poc] payment sent, id={:?}", payment_id);
			let deadline = Instant::now() + Duration::from_secs(timeout_secs);
			let mut outcome = "TIMEOUT".to_string();
			while Instant::now() < deadline {
				if let Some(event) = node.next_event() {
					println!("[poc] event: {:?}", event);
					match &event {
						ldk_node::Event::PaymentSuccessful { payment_id: pid, .. }
							if *pid == Some(payment_id) =>
						{
							outcome = "SUCCESS".to_string();
							node.event_handled().ok();
							break;
						},
						ldk_node::Event::PaymentFailed { payment_id: pid, reason, .. } => {
							if *pid == Some(payment_id) {
								outcome = format!("FAILED: {:?}", reason);
								node.event_handled().ok();
								break;
							}
						},
						_ => {},
					}
					node.event_handled().ok();
				} else {
					std::thread::sleep(Duration::from_millis(200));
				}
			}
			println!("PAY_RESULT: {}", outcome);
			node.stop().ok();
			if outcome != "SUCCESS" {
				std::process::exit(1);
			}
		},
		"open-channel" => {
			let peer_id = PublicKey::from_str(&arg(&args, "--node-id", ""))
				.expect("--node-id hex");
			let addr = SocketAddress::from_str(&arg(&args, "--addr", ""))
				.expect("--addr host:port");
			let amount_sats: u64 =
				arg(&args, "--amount-sats", "0").parse().expect("--amount-sats");
			let push_msat: u64 = arg(&args, "--push-msat", "0").parse().expect("--push-msat");
			assert!(amount_sats > 0, "--amount-sats wajib");
			let node = build_node();
			node.start().expect("start");
			wait_synced(&node);
			std::thread::sleep(Duration::from_secs(3));
			let user_channel_id = node
				.open_channel(peer_id, addr, amount_sats, Some(push_msat), None)
				.expect("open_channel");
			println!("CHANNEL_OPENED: {:?}", user_channel_id);
			// Biarkan handshake funding (open/accept/funding_created/signed)
			// + broadcast funding tx selesai sebelum stop.
			std::thread::sleep(Duration::from_secs(20));
			for ch in node.list_channels() {
				println!(
					"[poc] channel: id={:?} peer={} value={} nusan usable={} outbound={} msat inbound={} msat",
					ch.channel_id,
					ch.counterparty_node_id,
					ch.channel_value_sats,
					ch.is_usable,
					ch.outbound_capacity_msat,
					ch.inbound_capacity_msat
				);
			}
			node.stop().ok();
		},
		"list-channels" | "list-peers" | "list-payments" | "balances" => {
			let node = build_node();
			node.start().expect("start");
			wait_synced(&node);
			std::thread::sleep(Duration::from_secs(3));
			match cmd {
				"list-channels" => {
					for ch in node.list_channels() {
						println!(
							"CHANNEL id={:?} peer={} value={} nusan usable={} outbound={} msat inbound={} msat confirmations={:?}",
							ch.channel_id,
							ch.counterparty_node_id,
							ch.channel_value_sats,
							ch.is_usable,
							ch.outbound_capacity_msat,
							ch.inbound_capacity_msat,
							ch.confirmations,
						);
					}
				},
				"list-peers" => {
					for p in node.list_peers() {
						println!(
							"PEER id={} connected={} addr={:?}",
							p.node_id, p.is_connected, p.address
						);
					}
				},
				"list-payments" => {
					for p in node.list_payments() {
						println!(
							"PAYMENT id={:?} kind={:?} dir={:?} status={:?} amount_msat={:?}",
							p.id, p.kind, p.direction, p.status, p.amount_msat
						);
					}
				},
				_ => {
					let b = node.list_balances();
					println!(
						"BALANCES onchain_total={} spendable={} lightning_total={}",
						b.total_onchain_balance_sats,
						b.spendable_onchain_balance_sats,
						b.total_lightning_balance_sats
					);
				},
			}
			node.stop().ok();
		},
		_ => {
			eprintln!("perintah tidak dikenal: {}", cmd);
			std::process::exit(2);
		},
	}
}
