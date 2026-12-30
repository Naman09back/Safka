use crate::{
    broker::Broker,
    groups::ConsumerGroupManager,
    models::{ClientCommand, ServerEvent},
};
use std::sync::Arc;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::Mutex,
    time::{sleep, Duration},
};

pub async fn handle_client(
    stream: TcpStream,
    broker: Arc<Broker>,
    groups: Arc<Mutex<ConsumerGroupManager>>,
) {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match (&mut reader).take(1_048_577).read_line(&mut line).await {
            Ok(0) | Err(_) => return,
            Ok(n) if n > 1_048_576 => {
                let _ = send(
                    &mut writer,
                    &ServerEvent::Error {
                        message: "command exceeds 1 MiB".into(),
                    },
                )
                .await;
                return;
            }
            Ok(_) => {}
        }
        match serde_json::from_str::<ClientCommand>(line.trim()) {
            Ok(ClientCommand::Produce {
                topic,
                value,
                key,
                partition,
            }) => match broker.produce(&topic, value, key, partition) {
                Ok((partition, offset)) => {
                    if send(
                        &mut writer,
                        &ServerEvent::Ack {
                            topic,
                            partition,
                            offset,
                        },
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                }
                Err(error) => {
                    if send(
                        &mut writer,
                        &ServerEvent::Error {
                            message: error.to_string(),
                        },
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                }
            },
            Ok(ClientCommand::Ping) => {
                if send(&mut writer, &ServerEvent::Pong).await.is_err() {
                    return;
                }
            }
            Ok(ClientCommand::Subscribe {
                topic,
                group,
                consumer,
                from,
            }) => {
                subscribe(
                    &mut writer,
                    &mut reader,
                    broker,
                    groups,
                    (topic, group, consumer, from),
                )
                .await;
                return;
            }
            Err(error) => {
                if send(
                    &mut writer,
                    &ServerEvent::Error {
                        message: format!("invalid command: {error}"),
                    },
                )
                .await
                .is_err()
                {
                    return;
                }
            }
        }
    }
}
async fn subscribe<W: AsyncWrite + Unpin>(
    writer: &mut W,
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    broker: Arc<Broker>,
    groups: Arc<Mutex<ConsumerGroupManager>>,
    (topic, group, consumer, reset): (String, String, String, crate::models::OffsetReset),
) {
    let partitions = match broker.partition_count(&topic) {
        Ok(value) => value,
        Err(error) => {
            let _ = send(
                writer,
                &ServerEvent::Error {
                    message: error.to_string(),
                },
            )
            .await;
            return;
        }
    };
    let mut latest = Vec::with_capacity(partitions);
    for id in 0..partitions {
        match broker.latest_offset(&topic, id) {
            Ok(value) => latest.push(value),
            Err(error) => {
                let _ = send(
                    writer,
                    &ServerEvent::Error {
                        message: error.to_string(),
                    },
                )
                .await;
                return;
            }
        }
    }
    let joined = groups
        .lock()
        .await
        .join(&topic, &group, consumer.clone(), reset, &latest);
    let assigned = match joined {
        Ok(value) => value,
        Err(message) => {
            let _ = send(writer, &ServerEvent::Error { message }).await;
            return;
        }
    };
    let delivery = async {
        if send(
            writer,
            &ServerEvent::Subscribed {
                topic: topic.clone(),
                group: group.clone(),
                consumer: consumer.clone(),
                partitions: assigned,
            },
        )
        .await
        .is_err()
        {
            return;
        }
        loop {
            let assigned = groups.lock().await.assignments(&topic, &group, &consumer);
            let mut sent = false;
            for partition in assigned {
                let next = groups.lock().await.next_offset(&topic, &group, partition);
                let Ok(records) = broker.fetch(&topic, partition, next) else {
                    return;
                };
                for record in records {
                    if !groups
                        .lock()
                        .await
                        .owns(&topic, &group, &consumer, partition)
                    {
                        break;
                    }
                    let next_offset = record.offset + 1;
                    if send(
                        writer,
                        &ServerEvent::Record {
                            topic: topic.clone(),
                            partition,
                            record,
                        },
                    )
                    .await
                    .is_err()
                    {
                        return;
                    }
                    let result = groups.lock().await.commit(
                        &topic,
                        &group,
                        &consumer,
                        partition,
                        next_offset,
                    );
                    if let Err(error) = result {
                        eprintln!("checkpoint failed: {error}");
                        let _ = send(
                            writer,
                            &ServerEvent::Error {
                                message: "checkpoint failed".into(),
                            },
                        )
                        .await;
                        return;
                    }
                    sent = true;
                }
            }
            if !sent {
                sleep(Duration::from_millis(150)).await;
            }
        }
    };
    tokio::select! { _=reader.fill_buf()=>{}, _=delivery=>{} }
    groups
        .lock()
        .await
        .leave(&topic, &group, &consumer, partitions);
}
async fn send<W: AsyncWrite + Unpin>(writer: &mut W, event: &ServerEvent) -> std::io::Result<()> {
    let mut payload = serde_json::to_vec(event)?;
    payload.push(b'\n');
    tokio::time::timeout(Duration::from_secs(10), writer.write_all(&payload)).await?
}
