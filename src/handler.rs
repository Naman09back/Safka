use crate::{broker::Broker, groups::ConsumerGroupManager, models::{ClientCommand, ServerEvent}};
use std::sync::Arc;
use tokio::{io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader}, net::TcpStream, sync::Mutex, time::{sleep, Duration}};

pub async fn handle_client(stream: TcpStream, broker: Arc<Broker>, groups: Arc<Mutex<ConsumerGroupManager>>) {
    let (reader, mut writer) = stream.into_split(); let mut reader = BufReader::new(reader); let mut line = String::new();
    loop { line.clear(); match reader.read_line(&mut line).await { Ok(0) | Err(_) => return, Ok(_) => {} }
        match serde_json::from_str::<ClientCommand>(line.trim()) {
            Ok(ClientCommand::Produce { topic, value, key, partition }) => match broker.produce(&topic, value, key, partition) { Ok((partition, offset)) => { if send(&mut writer, &ServerEvent::Ack { topic, partition, offset }).await.is_err() { return; } }, Err(error) => { if send(&mut writer, &ServerEvent::Error { message: error.to_string() }).await.is_err() { return; } } },
            Ok(ClientCommand::Ping) => { if send(&mut writer, &ServerEvent::Pong).await.is_err() { return; } },
            Ok(ClientCommand::Subscribe { topic, group, consumer, from }) => { subscribe(&mut writer, broker.clone(), groups.clone(), topic, group, consumer, from).await; return; },
            Err(error) => { if send(&mut writer, &ServerEvent::Error { message: format!("invalid command: {error}") }).await.is_err() { return; } }
        }
    }
}
async fn subscribe<W: AsyncWrite + Unpin>(writer: &mut W, broker: Arc<Broker>, groups: Arc<Mutex<ConsumerGroupManager>>, topic: String, group: String, consumer: String, reset: crate::models::OffsetReset) {
    let partitions = match broker.partition_count(&topic) { Ok(value) => value, Err(error) => { let _ = send(writer, &ServerEvent::Error { message: error.to_string() }).await; return; } };
    let mut latest = Vec::with_capacity(partitions); for id in 0..partitions { match broker.latest_offset(&topic, id) { Ok(value) => latest.push(value), Err(error) => { let _ = send(writer, &ServerEvent::Error { message: error.to_string() }).await; return; } } }
    let assigned = match groups.lock().await.join(&topic, &group, consumer.clone(), partitions, reset, &latest) { Ok(value) => value, Err(message) => { let _ = send(writer, &ServerEvent::Error { message }).await; return; } };
    if send(writer, &ServerEvent::Subscribed { topic: topic.clone(), group: group.clone(), consumer: consumer.clone(), partitions: assigned }).await.is_err() { return; }
    loop { let assigned = groups.lock().await.assignments(&topic, &group, &consumer); let mut sent = false;
        for partition in assigned { let next = groups.lock().await.next_offset(&topic, &group, partition); match broker.fetch(&topic, partition, next) { Ok(records) => for record in records { let next_offset = record.offset + 1; if send(writer, &ServerEvent::Record { topic: topic.clone(), partition, record }).await.is_err() { groups.lock().await.leave(&topic, &group, &consumer, partitions); return; } groups.lock().await.commit(&topic, &group, partition, next_offset); sent = true; }, Err(_) => {} } }
        if !sent { sleep(Duration::from_millis(150)).await; }
    }
}
async fn send<W: AsyncWrite + Unpin>(writer: &mut W, event: &ServerEvent) -> std::io::Result<()> { let payload = serde_json::to_string(event).expect("server events serialize"); writer.write_all(payload.as_bytes()).await?; writer.write_all(b"\n").await; writer.flush().await }
