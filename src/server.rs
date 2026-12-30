use crate::{
    broker::{Broker, BrokerConfig},
    groups::ConsumerGroupManager,
    handler::handle_client,
};
use anyhow::Result;
use std::{env, path::PathBuf, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Mutex,
};

pub async fn start() -> Result<()> {
    let host = setting("SAFKA_HOST", "127.0.0.1".parse::<std::net::IpAddr>()?)?;
    let tcp_port = setting("SAFKA_PORT", 9000u16)?;
    let http_port = setting("SAFKA_HTTP_PORT", 8080u16)?;
    let config = BrokerConfig {
        data_dir: env::var("SAFKA_DATA_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("data")),
        partitions: setting("SAFKA_PARTITIONS", 3usize)?,
        retention: setting("SAFKA_RETENTION", 1_000usize)?,
    };
    let groups = Arc::new(Mutex::new(ConsumerGroupManager::persistent(
        config.data_dir.clone(),
    )));
    let broker = Arc::new(Broker::new(config)?);
    println!("Safka TCP protocol: {host}:{tcp_port}");
    println!("Safka dashboard:    http://{host}:{http_port}");
    tokio::try_join!(
        run_tcp(host, tcp_port, broker.clone(), groups),
        run_http(host, http_port, broker)
    )?;
    Ok(())
}
async fn run_tcp(
    host: std::net::IpAddr,
    port: u16,
    broker: Arc<Broker>,
    groups: Arc<Mutex<ConsumerGroupManager>>,
) -> Result<()> {
    let listener = TcpListener::bind((host, port)).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        tokio::spawn(handle_client(stream, broker.clone(), groups.clone()));
    }
}
async fn run_http(host: std::net::IpAddr, port: u16, broker: Arc<Broker>) -> Result<()> {
    let listener = TcpListener::bind((host, port)).await?;
    loop {
        let (stream, _) = listener.accept().await?;
        let broker = broker.clone();
        tokio::spawn(async move {
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                serve_http(stream, broker),
            )
            .await;
        });
    }
}
async fn serve_http(stream: TcpStream, broker: Arc<Broker>) -> std::io::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader.take(16384));
    let mut request = String::new();
    reader.read_line(&mut request).await?;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).await?;
        if header.is_empty() {
            return Ok(());
        }
        if header == "\r\n" || header == "\n" {
            break;
        }
    }
    let path = request.split_whitespace().nth(1).unwrap_or("/");
    let (status, content_type, body) = match path {
        "/" => (
            "200 OK",
            "text/html; charset=utf-8",
            include_str!("../web/index.html").to_owned(),
        ),
        "/api/v1/topics" => (
            "200 OK",
            "application/json",
            serde_json::to_string(&broker.topics()).unwrap_or_else(|_| "[]".into()),
        ),
        "/health" => ("200 OK", "application/json", "{\"status\":\"ok\"}".into()),
        _ => (
            "404 Not Found",
            "application/json",
            "{\"error\":\"not found\"}".into(),
        ),
    };
    writer.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await?;
    writer.write_all(body.as_bytes()).await
}
fn setting<T: std::str::FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env::var(name) {
        Ok(value) => Ok(value.parse()?),
        Err(_) => Ok(default),
    }
}
