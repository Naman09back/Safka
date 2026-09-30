use crate::{broker::{Broker, BrokerConfig}, groups::ConsumerGroupManager, handler::handle_client};
use anyhow::Result;
use std::{env, path::PathBuf, sync::Arc};
use tokio::{io::{AsyncBufReadExt, AsyncWriteExt, BufReader}, net::{TcpListener, TcpStream}, sync::Mutex};

pub async fn start() -> Result<()> {
    let tcp_port = setting("SAFKA_PORT", 9000u16)?; let http_port = setting("SAFKA_HTTP_PORT", 8080u16)?;
    let config = BrokerConfig { data_dir: env::var("SAFKA_DATA_DIR").map(PathBuf::from).unwrap_or_else(|_| PathBuf::from("data")), partitions: setting("SAFKA_PARTITIONS", 3usize)?, retention: setting("SAFKA_RETENTION", 1_000usize)? };
    let broker = Arc::new(Broker::new(config)?); let groups = Arc::new(Mutex::new(ConsumerGroupManager::default()));
    println!("Safka TCP protocol: 127.0.0.1:{tcp_port}"); println!("Safka dashboard:    http://127.0.0.1:{http_port}");
    tokio::try_join!(run_tcp(tcp_port, broker.clone(), groups), run_http(http_port, broker))?; Ok(())
}
async fn run_tcp(port: u16, broker: Arc<Broker>, groups: Arc<Mutex<ConsumerGroupManager>>) -> Result<()> { let listener = TcpListener::bind(("0.0.0.0", port)).await?; loop { let (stream, _) = listener.accept().await?; tokio::spawn(handle_client(stream, broker.clone(), groups.clone())); } }
async fn run_http(port: u16, broker: Arc<Broker>) -> Result<()> { let listener = TcpListener::bind(("0.0.0.0", port)).await?; loop { let (stream, _) = listener.accept().await?; let broker = broker.clone(); tokio::spawn(async move { let _ = serve_http(stream, broker).await; }); } }
async fn serve_http(stream: TcpStream, broker: Arc<Broker>) -> std::io::Result<()> {
    let (reader, mut writer) = stream.into_split(); let mut reader = BufReader::new(reader); let mut request = String::new(); reader.read_line(&mut request).await?;
    loop { let mut header = String::new(); reader.read_line(&mut header).await?; if header == "\r\n" || header.is_empty() { break; } }
    let path = request.split_whitespace().nth(1).unwrap_or("/");
    let (status, content_type, body) = match path { "/" => ("200 OK", "text/html; charset=utf-8", include_str!("../web/index.html").to_owned()), "/api/v1/topics" => ("200 OK", "application/json", serde_json::to_string(&broker.topics()).unwrap_or_else(|_| "[]".into())), "/health" => ("200 OK", "application/json", "{\"status\":\"ok\"}".into()), _ => ("404 Not Found", "application/json", "{\"error\":\"not found\"}".into()) };
    writer.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await?; writer.write_all(body.as_bytes()).await
}
fn setting<T: std::str::FromStr>(name: &str, default: T) -> Result<T> where T::Err: std::error::Error + Send + Sync + 'static { match env::var(name) { Ok(value) => Ok(value.parse()?), Err(_) => Ok(default) } }
