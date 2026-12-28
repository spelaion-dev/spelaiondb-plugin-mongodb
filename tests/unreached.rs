//! A server that is not there: the plugin says why as soon as the system does, instead of trying
//! until the connection's limit (SpelaionDB's SDB-795). No server is needed.

use std::time::Duration;

use spelaion_driver_api::{ConnectParams, Driver, DriverError};
use spelaion_plugin_host::Plugin;
use tokio::net::{TcpListener, TcpStream, lookup_host};

const PROGRAM: &str = env!("CARGO_BIN_EXE_spelaiondb-plugin-mongodb");

fn params(host: &str, port: u16, limit: Duration) -> ConnectParams {
    ConnectParams {
        host: host.into(),
        port,
        connect_timeout: Some(limit),
        ..Default::default()
    }
}

/// Why connecting to `host` and `port` failed, said long before the connection's limit.
async fn why(host: &str, port: u16) -> String {
    let limit = Duration::from_secs(120);
    let driver = Plugin::new(PROGRAM).driver("mongodb");
    let params = params(host, port, limit);
    let refused = tokio::time::timeout(limit / 4, driver.connect(&params))
        .await
        .expect("it says why without waiting for the limit");
    match refused.err().expect("there is no server") {
        DriverError::Connection(text) => text,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_name_that_is_not_found_is_said_at_once() {
    let system = lookup_host(("nohost.invalid", 27017))
        .await
        .err()
        .expect("a reserved name");
    assert_eq!(
        why("nohost.invalid", 27017).await,
        format!("could not reach nohost.invalid:27017: {system}")
    );
}

#[tokio::test]
async fn a_refused_connection_is_said_at_once() {
    // Taken and let go: nothing listens there.
    let address = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
    };
    let system = TcpStream::connect(address)
        .await
        .expect_err("a closed port");
    assert_eq!(
        why("127.0.0.1", address.port()).await,
        format!("could not reach {address}: {system}")
    );
}

/// The core opens every route: the server's own address, which is reachable here, is never
/// tried when the core gives another one to connect to (SpelaionDB's ADR-041).
#[tokio::test]
async fn through_a_route_the_servers_own_address_is_never_tried() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let route = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = server.local_addr().unwrap().port();
    let mut params = params("127.0.0.1", port, Duration::from_secs(3));
    params.connect_addr = Some(route.local_addr().unwrap());
    let driver = Plugin::new(PROGRAM).driver("mongodb");
    tokio::select! {
        biased;
        _ = server.accept() => panic!("it went around the route"),
        // Nobody answers at the end of this route.
        ended = driver.connect(&params) => assert!(ended.is_err()),
    }
    tokio::time::timeout(Duration::from_secs(1), route.accept())
        .await
        .expect("it went through the route")
        .unwrap();
}
