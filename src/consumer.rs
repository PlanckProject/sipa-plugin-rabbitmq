use std::{collections::BTreeMap, future::Future, time::Duration};

use futures_util::{Stream, StreamExt};
use lapin::{
    Channel, Consumer,
    message::Delivery,
    options::{BasicAckOptions, BasicCancelOptions, BasicConsumeOptions, BasicQosOptions},
    types::{FieldTable, ShortString},
};
use sipa_plugin_sdk::{
    Payload, PluginError, PluginRequest, PluginStream, StreamCommand, StreamEvent,
};
use tokio::sync::mpsc;

use crate::{
    config::{
        Broker, DEFAULT_PREFETCH, MAX_PREFETCH, deadline, execution_error, flag, invalid, number,
        queue_name,
    },
    message::delivery_event,
};

pub async fn open(request: PluginRequest) -> Result<PluginStream, PluginError> {
    let queue = queue_name(&request.params)?;
    let prefetch = number(&request.params, "prefetch", DEFAULT_PREFETCH, MAX_PREFETCH)?;
    let acknowledge = flag(&request.params, "acknowledge")?;
    let broker = Broker::parse(&request.connection)?;
    let timeout = broker.timeout;
    let (connection, channel, mut consumer) = deadline(timeout, async {
        let (connection, channel) = broker.connect().await?;
        channel
            .basic_qos(prefetch, BasicQosOptions::default())
            .await
            .map_err(execution_error)?;
        let consumer = if acknowledge {
            None
        } else {
            Some(subscribe(&channel, queue.clone()).await?)
        };
        Ok((connection, channel, consumer))
    })
    .await?;

    let subscription = Subscription {
        queue: queue.to_string(),
        prefetch,
        acknowledge,
        timeout,
    };
    let (command_tx, commands) = mpsc::channel(8);
    let (events, event_rx) = mpsc::channel(4);
    tokio::spawn(async move {
        let start = async {
            Ok(match &mut consumer {
                Some(active) => active,
                slot @ None => slot.insert(subscribe(&channel, queue).await?),
            })
        };
        let outcome = subscription.forward(start, commands, &events).await;
        let shutdown = deadline(Duration::from_secs(2), async move {
            if let Some(consumer) = consumer
                && channel.status().connected()
            {
                channel
                    .basic_cancel(consumer.tag(), BasicCancelOptions::default())
                    .await
                    .map_err(execution_error)?;
            }
            if connection.status().connected() {
                connection
                    .close(200, "OK".into())
                    .await
                    .map_err(execution_error)?;
            }
            Ok(())
        })
        .await;
        let reason = match outcome.and_then(|reason| shutdown.map(|()| reason)) {
            Ok(reason) => reason,
            Err(err) => {
                let message = err.to_string();
                let _ = events
                    .send(StreamEvent::Error {
                        message: message.clone(),
                    })
                    .await;
                Some(message)
            }
        };
        let _ = events.send(StreamEvent::Closed { reason }).await;
    });
    Ok(PluginStream::new(command_tx, event_rx))
}

async fn subscribe(channel: &Channel, queue: ShortString) -> Result<Consumer, PluginError> {
    channel
        .basic_consume(
            queue,
            "".into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await
        .map_err(execution_error)
}

struct Subscription {
    queue: String,
    prefetch: u16,
    acknowledge: bool,
    timeout: Duration,
}

impl Subscription {
    async fn forward<S: Stream<Item = lapin::Result<Delivery>> + Unpin>(
        &self,
        start: impl Future<Output = Result<S, PluginError>>,
        mut commands: mpsc::Receiver<StreamCommand>,
        events: &mpsc::Sender<StreamEvent>,
    ) -> Result<Option<String>, PluginError> {
        let mode = if self.acknowledge {
            "consume"
        } else {
            "preview"
        };
        let mut metadata = BTreeMap::from([
            ("queue".into(), self.queue.clone()),
            ("prefetch".into(), self.prefetch.to_string()),
            ("mode".into(), mode.into()),
        ]);
        if self.acknowledge {
            metadata.insert("confirmation".into(), "Send START within 60 seconds".into());
        }
        if events
            .send(StreamEvent::Connected { metadata })
            .await
            .is_err()
        {
            return Ok(None);
        }
        if self.acknowledge {
            let command = tokio::select! {
                biased;
                _ = events.closed() => return Ok(None),
                command = commands.recv() => command,
                _ = tokio::time::sleep(Duration::from_secs(60)) => {
                    return Ok(Some("No START received; consumption canceled".into()));
                }
            };
            match command {
                Some(StreamCommand::Send {
                    payload: Payload::Text(text),
                    ..
                }) if text.trim() == "START" => {}
                Some(StreamCommand::Close { reason }) => return Ok(reason),
                None => return Ok(None),
                _ => return Err(invalid("Reconnect and send START to confirm consumption")),
            }
        }
        let mut deliveries = deadline(self.timeout, start).await?;
        let preview_timeout = tokio::time::sleep(self.timeout);
        tokio::pin!(preview_timeout);
        let mut previewed = 0;
        let mut notice: Option<&str> = None;
        loop {
            let next = tokio::select! {
                biased;
                _ = events.closed() => return Ok(None),
                _ = &mut preview_timeout, if !self.acknowledge => {
                    return Ok(Some("Preview timed out; releasing unacknowledged messages".into()));
                }
                permit = events.reserve(), if notice.is_some() => {
                    let Ok(permit) = permit else { return Ok(None) };
                    if let Some(message) = notice.take() {
                        permit.send(StreamEvent::Error { message: message.into() });
                    }
                    continue;
                }
                command = commands.recv() => {
                    notice = Some(match command {
                        None => return Ok(None),
                        Some(StreamCommand::Close { reason }) => return Ok(reason),
                        Some(StreamCommand::Send { .. }) => "Use Publish message to send to RabbitMQ",
                        Some(StreamCommand::Ping) => "RabbitMQ heartbeats are automatic; manual ping is not supported",
                    });
                    continue;
                }
                next = async {
                    let permit = events.reserve().await.ok()?;
                    Some((permit, deliveries.next().await?))
                }, if notice.is_none() => next,
            };
            let Some((permit, delivery)) = next else {
                return Ok(Some("RabbitMQ ended the subscription".into()));
            };
            let delivery = delivery.map_err(execution_error)?;
            let event = delivery_event(&self.queue, &delivery)?;
            if events.is_closed() {
                return Ok(None);
            }
            permit.send(event);
            if self.acknowledge {
                let acknowledged = deadline(self.timeout, async {
                    delivery
                        .ack(BasicAckOptions::default())
                        .await
                        .map_err(execution_error)
                })
                .await?;
                if !acknowledged {
                    return Err(PluginError::ExecutionFailed(
                        "Could not acknowledge the delivery".into(),
                    ));
                }
            } else {
                previewed += 1;
                if previewed == self.prefetch {
                    return Ok(Some(
                        "Preview limit reached; releasing unacknowledged messages".into(),
                    ));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;
    use std::future::ready;

    fn subscription(acknowledge: bool) -> Subscription {
        Subscription {
            queue: "orders".into(),
            prefetch: 1,
            acknowledge,
            timeout: Duration::from_secs(1),
        }
    }

    fn start_command() -> StreamCommand {
        StreamCommand::Send {
            metadata: BTreeMap::new(),
            payload: Payload::Text("START".into()),
        }
    }

    #[tokio::test]
    async fn closing_before_confirmation_never_subscribes() {
        let (tx, commands) = mpsc::channel(1);
        let (events, mut rx) = mpsc::channel(1);
        let mut subscribed = false;
        let start = async {
            subscribed = true;
            Ok(stream::empty())
        };
        let close = async {
            assert!(matches!(
                rx.recv().await,
                Some(StreamEvent::Connected { .. })
            ));
            tx.send(StreamCommand::Close { reason: None })
                .await
                .unwrap();
        };
        let consumer = subscription(true);
        let (outcome, ()) = tokio::join!(consumer.forward(start, commands, &events), close);
        assert_eq!(outcome.unwrap(), None);
        assert!(!subscribed);
    }

    #[tokio::test]
    async fn idle_preview_expires_without_a_disconnect_command() {
        let mut preview = subscription(false);
        preview.timeout = Duration::from_millis(1);
        let (_tx, commands) = mpsc::channel(1);
        let (events, _rx) = mpsc::channel(2);
        let reason = deadline(
            Duration::from_secs(1),
            preview.forward(ready(Ok(stream::pending())), commands, &events),
        )
        .await
        .unwrap();
        assert!(reason.is_some_and(|reason| reason.contains("timed out")));
    }

    #[tokio::test]
    async fn preview_stops_at_prefetch_and_only_explicit_consumption_acks() {
        for acknowledge in [false, true] {
            let first = Delivery::mock(1, "".into(), "orders".into(), false, vec![]);
            let acker = first.acker.clone();
            let second = Delivery::mock(2, "".into(), "orders".into(), false, vec![]);
            let deliveries = stream::iter([Ok(first), Ok(second)]);
            let (tx, commands) = mpsc::channel(1);
            if acknowledge {
                tx.send(start_command()).await.unwrap();
            }
            let (events, mut rx) = mpsc::channel(4);
            subscription(acknowledge)
                .forward(ready(Ok(deliveries)), commands, &events)
                .await
                .unwrap();
            assert!(matches!(rx.try_recv(), Ok(StreamEvent::Connected { .. })));
            assert!(matches!(rx.try_recv(), Ok(StreamEvent::Message { .. })));
            assert_eq!(rx.len(), usize::from(acknowledge));
            assert_eq!(acker.usable(), !acknowledge);
        }
    }

    #[tokio::test]
    async fn disconnect_takes_priority_even_with_a_full_output_channel() {
        let delivery = Delivery::mock(1, "".into(), "orders".into(), false, vec![]);
        let acker = delivery.acker.clone();
        let (tx, commands) = mpsc::channel(3);
        let (events, _rx) = mpsc::channel(1);
        tx.send(start_command()).await.unwrap();
        tx.send(StreamCommand::Ping).await.unwrap();
        tx.send(StreamCommand::Close {
            reason: Some("stop".into()),
        })
        .await
        .unwrap();
        let result = deadline(
            Duration::from_secs(1),
            subscription(true).forward(ready(Ok(stream::iter([Ok(delivery)]))), commands, &events),
        )
        .await
        .unwrap();
        assert_eq!(result.as_deref(), Some("stop"));
        assert!(acker.usable());
    }
}
