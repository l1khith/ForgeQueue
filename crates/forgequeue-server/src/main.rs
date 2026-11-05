use std::net::SocketAddr;
use std::path::PathBuf;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use forgequeue_broker::engine::BrokerEngine;
use forgequeue_server::TcpDataServer;
use forgequeue_server::api::create_router;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. Initialize tracing subscriber
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "forgequeue=info,tower_http=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    // 2. Determine configuration from environment or defaults
    let host = std::env::var("FORGEQUEUE_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port: u16 = match std::env::var("FORGEQUEUE_PORT") {
        Ok(p) => match p.parse() {
            Ok(val) => val,
            Err(_) => 3000,
        },
        Err(_) => 3000,
    };

    let data_dir = match std::env::var("FORGEQUEUE_DATA_DIR") {
        Ok(d) => PathBuf::from(d),
        Err(_) => PathBuf::from("./data/forgequeue"),
    };

    let default_partitions: u32 = match std::env::var("FORGEQUEUE_DEFAULT_PARTITIONS") {
        Ok(p) => match p.parse() {
            Ok(val) => val,
            Err(_) => 3,
        },
        Err(_) => 3,
    };

    println!(
        r#"
  ███████╗ ██████╗ ██████╗  ██████╗ ███████╗ ██████╗ ██╗   ██╗███████╗██╗   ██╗███████╗
  ██╔════╝██╔═══██╗██╔══██╗██╔════╝ ██╔════╝██╔═══██╗██║   ██║██╔════╝██║   ██║██╔════╝
  █████╗  ██║   ██║██████╔╝██║  ███╗█████╗  ██║   ██║██║   ██║█████╗  ██║   ██║█████╗  
  ██╔══╝  ██║   ██║██╔══██╗██║   ██║██╔══╝  ██║▄▄ ██║██║   ██║██╔══╝  ██║   ██║██╔══╝  
  ██║     ╚██████╔╝██║  ██║╚██████╔╝███████╗╚██████╔╝╚██████╔╝███████╗╚██████╔╝███████╗
  ╚═╝      ╚═════╝ ╚═╝  ╚═╝ ╚═════╝ ╚══════╝ ╚══▀▀═╝  ╚═════╝ ╚══════╝ ╚═════╝ ╚══════╝
    "#
    );

    tracing::info!("Initializing storage engine at: {:?}", data_dir);

    // 3. Start Broker Engine
    let broker = BrokerEngine::start(&data_dir, default_partitions, None, None)?;

    // 4. Launch TCP Data Plane Server (Port 9092)
    let tcp_port: u16 = match std::env::var("FORGEQUEUE_TCP_PORT") {
        Ok(p) => match p.parse() {
            Ok(val) => val,
            Err(_) => 9092,
        },
        Err(_) => 9092,
    };
    let tcp_addr: SocketAddr = format!("{}:{}", host, tcp_port).parse()?;
    let tcp_server = TcpDataServer::new(std::sync::Arc::clone(&broker), tcp_addr);
    tokio::spawn(async move {
        if let Err(e) = tcp_server.run().await {
            tracing::error!("TCP Data Plane error: {:?}", e);
        }
    });

    // 5. Assemble HTTP Control Plane Router
    let app = create_router(broker);

    // 6. Bind HTTP TCP listener (Port 3000)
    let addr: SocketAddr = format!("{}:{}", host, port).parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;

    tracing::info!("ForgeQueue HTTP Console: http://{}", addr);
    tracing::info!("ForgeQueue TCP Data Plane: tcp://{}", tcp_addr);
    tracing::info!("Health check: http://{}/health", addr);
    tracing::info!("Metrics: http://{}/metrics", addr);
    tracing::info!("Topics API: http://{}/api/v1/topics", addr);

    // 7. Serve HTTP with graceful shutdown
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    tracing::info!("ForgeQueue broker shutdown complete.");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut stream) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            stream.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    tracing::info!("Graceful shutdown initiated...");
}
