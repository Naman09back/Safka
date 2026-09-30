mod broker;
mod groups;
mod handler;
mod models;
mod server;
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    server::start().await
}
