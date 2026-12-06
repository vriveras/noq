//! Tests of the mesh-fabric patches carried on `vriveras/noq` (`mesh/1.5.x-patches`).
//!
//! - F3: the interval between two tail-loss probes is capped, so a stream with data in
//!   flight is probed again soon after a long blackout ends.
//! - mesh-fabric#275: a server whose TLS handshake fails on a later Initial packet of a
//!   multi-packet ClientHello sends CONNECTION_CLOSE on the unvalidated path, within the
//!   anti-amplification limit.

use super::*;

/// mesh-fabric ADR 0007 M3: on a connection that survived an outage, traffic resumes
/// within 5 s of restoration (`RECOVERY_S` of PRF-010).
const M3_RESUME: Duration = Duration::from_secs(5);
/// PRF-010 R2: a total blackout of 30 s.
const BLACKOUT: Duration = Duration::from_secs(30);
/// Stream data written when the blackout starts, well over the initial congestion window.
const IN_FLIGHT: usize = 64 * 1024;

/// The transport mesh-fabric runs: a 60 s idle timeout and a 2 s keep-alive
/// (`mesh-iroh` `DEFAULT_IDLE_TIMEOUT`, `KEEP_ALIVE_INTERVAL`).
fn mesh_transport() -> TransportConfig {
    let mut transport = TransportConfig {
        initial_rtt: Duration::from_millis(10),
        ..TransportConfig::default()
    };
    transport
        .max_idle_timeout(Some(VarInt::from_u32(60_000).into()))
        .keep_alive_interval(Some(Duration::from_secs(2)));
    transport
}

/// One simulated step, recording when the client sent datagrams. In a blackout nothing
/// sent by either side is delivered.
fn step(pair: &mut ConnPair, blackout: bool, client_sends: &mut Vec<Instant>) -> bool {
    let sent = pair.stats(Client).udp_tx.datagrams;
    pair.drive_client();
    if pair.stats(Client).udp_tx.datagrams > sent {
        client_sends.push(pair.time);
    }
    if blackout {
        pair.server.inbound.clear();
    }
    pair.drive_server();
    if blackout {
        pair.client.inbound.clear();
    }
    pair.advance_time()
}

struct Blackout {
    /// Every client send time during the blackout.
    sends: Vec<Instant>,
    /// The restore: right after the client's first send at or after `BLACKOUT`, so its
    /// next send is a whole probe interval away (the worst phase).
    restored: Instant,
    /// The client's first send after the restore.
    first_probe: Instant,
    /// When the server first received stream data after the restore.
    resumed: Option<Instant>,
}

/// A stream with data in flight through a total blackout of [`BLACKOUT`] (PRF-010 R2).
fn blackout_with_data_in_flight(transport: TransportConfig) -> Blackout {
    let _guard = subscribe();
    let mut pair = ConnPair::builder()
        .with_latency(Duration::from_millis(25))
        .with_transport_cfg(transport)
        .connect();
    let mut sends = Vec::new();

    let stream = pair.streams(Client).open(Dir::Bi).unwrap();
    pair.send_stream(Client, stream).write(b"before").unwrap();
    let settled = pair.time + Duration::from_secs(1);
    while pair.time < settled && step(&mut pair, false, &mut sends) {}
    assert_eq!(
        pair.stats(Server).frame_rx.stream,
        1,
        "the first write arrived"
    );

    let dark = pair.time;
    // More than the congestion window: the stream's data in flight then blocks the
    // keep-alive PINGs, as in PRF-010 R2, and only tail-loss probes leave.
    let in_flight = vec![0xa5; IN_FLIGHT];
    let mut written = 0;
    while written < in_flight.len() {
        written += pair
            .send_stream(Client, stream)
            .write(&in_flight[written..])
            .unwrap();
    }
    sends.clear();
    loop {
        assert!(
            step(&mut pair, true, &mut sends),
            "connection idle in the blackout"
        );
        if sends.last().is_some_and(|sent| *sent >= dark + BLACKOUT) {
            break;
        }
    }
    let restored = pair.time;
    info!(
        sends = ?sends.iter().map(|sent| *sent - dark).collect::<Vec<_>>(),
        "client sends in the blackout"
    );

    let mut after = Vec::new();
    let mut resumed = None;
    let received = pair.stats(Server).frame_rx.stream;
    let observe = restored + Duration::from_secs(20);
    while pair.time < observe && resumed.is_none() {
        assert!(
            step(&mut pair, false, &mut after),
            "connection idle after the restore"
        );
        if pair.stats(Server).frame_rx.stream > received {
            resumed = Some(pair.time);
        }
    }
    let first_probe = *after.first().expect("a client send after the restore");
    Blackout {
        sends,
        restored,
        first_probe,
        resumed,
    }
}

/// F3, PRF-010 R2: after a 30 s blackout, the first probe of the stream's data in
/// flight is sent within ADR 0007 M3's 5 s of the restore, and the data arrives within
/// it, whatever the restore's phase against the probes.
#[test]
fn a_probe_follows_a_30_second_blackout_within_the_m3_bound() {
    let run = blackout_with_data_in_flight(mesh_transport());
    let probe_after = run.first_probe - run.restored;
    assert!(
        probe_after <= M3_RESUME,
        "first probe {probe_after:?} after the restore, over {M3_RESUME:?}"
    );
    let resumed = run
        .resumed
        .expect("stream data delivered after the restore")
        - run.restored;
    assert!(
        resumed <= M3_RESUME,
        "stream resumed {resumed:?} after the restore, over {M3_RESUME:?}"
    );
}

/// F3: once backed off, probes in a blackout are at most the 2 s cap of a 60 s idle
/// timeout apart (`MAX_PTO_INTERVAL`), not a growing step.
#[test]
fn probes_in_a_long_blackout_stay_at_the_interval_cap() {
    let run = blackout_with_data_in_flight(mesh_transport());
    let widest = run
        .sends
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .expect("probes in the blackout");
    assert!(
        widest <= Duration::from_secs(2),
        "probes {widest:?} apart in the blackout"
    );
}

/// F3: [`TransportConfig::max_pto_interval`] overrides the derived cap.
#[test]
fn a_configured_pto_interval_cap_is_honoured() {
    let mut transport = mesh_transport();
    transport.max_pto_interval(Some(Duration::from_secs(4)));
    let run = blackout_with_data_in_flight(transport);
    let widest = run
        .sends
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .expect("probes in the blackout");
    assert!(
        widest > Duration::from_secs(2) && widest <= Duration::from_secs(4),
        "probes {widest:?} apart in the blackout"
    );
}

/// The client of mesh-fabric#275: a ClientHello of several Initial packets (here through
/// many ALPN protocols, like the hybrid post-quantum key share does) that the server
/// refuses (no common ALPN) only once it has the whole ClientHello.
fn refused_multi_packet_client_hello() -> (Pair, ConnectionHandle) {
    let server_config =
        ServerConfig::with_crypto(Arc::new(server_crypto_with_alpn(vec![b"served".to_vec()])));
    let mut pair = Pair::new(Arc::new(EndpointConfig::default()), server_config);
    let alpns = (0..400u32).map(|x| x.to_be_bytes().to_vec()).collect();
    let client_ch = pair.begin_connect(ClientConfig::new(Arc::new(client_crypto_with_alpn(alpns))));
    (pair, client_ch)
}

/// mesh-fabric#275: the client learns of the refusal (TLS alert 120) at once, not at its
/// idle timeout.
#[test]
fn a_refused_multi_packet_client_hello_is_closed_promptly() {
    let _guard = subscribe();
    let (mut pair, client_ch) = refused_multi_packet_client_hello();
    let start = pair.time;
    let mut initials = 0;
    let lost = loop {
        let sent = pair.client_conn_mut(client_ch).stats().udp_tx.datagrams;
        pair.drive_client();
        if pair.time == start {
            initials += pair.client_conn_mut(client_ch).stats().udp_tx.datagrams - sent;
        }
        pair.drive_server();
        let mut event = None;
        while let Some(next) = pair.client_conn_mut(client_ch).poll() {
            if let Event::ConnectionLost { reason } = next {
                event = Some(reason);
            }
        }
        if let Some(reason) = event {
            break reason;
        }
        assert!(pair.advance_time(), "client idle without a connection loss");
    };
    assert!(initials >= 2, "the ClientHello took {initials} datagram(s)");
    let took = pair.time - start;
    assert_matches!(
        lost,
        ConnectionError::ConnectionClosed(close)
            if close.error_code == TransportErrorCode::crypto(0x78)
    );
    assert!(took < Duration::from_secs(1), "closed after {took:?}");
}

/// mesh-fabric#275: the close on the unvalidated path stays within the anti-amplification
/// limit (RFC 9000 §8.1, §10.2.1): the server sends at most 3 times the bytes it received,
/// also while the client keeps retransmitting.
#[test]
fn the_close_on_an_unvalidated_path_respects_anti_amplification() {
    let _guard = subscribe();
    let (mut pair, client_ch) = refused_multi_packet_client_hello();
    let end = pair.time + Duration::from_secs(3);
    while pair.time < end {
        pair.drive_client();
        pair.drive_server();
        if !pair.advance_time() {
            break;
        }
    }
    let _ = pair.client_conn_mut(client_ch).poll();
    let server = pair
        .server
        .connections
        .values_mut()
        .next()
        .expect("the server accepted the connection");
    let stats = server.stats();
    assert!(
        stats.frame_tx.connection_close >= 1,
        "no CONNECTION_CLOSE sent"
    );
    assert!(
        stats.udp_tx.bytes <= 3 * stats.udp_rx.bytes,
        "server sent {} bytes for {} received",
        stats.udp_tx.bytes,
        stats.udp_rx.bytes
    );
}
