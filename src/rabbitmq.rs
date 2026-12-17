use std::{collections::BTreeMap, time::Instant};

use lapin::{
    Confirmation,
    options::{BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions},
    types::{FieldTable, ShortString},
};
use serde_json::{Value, json};
use sipa_plugin_sdk::{
    ClientPlugin, FormSchema, KERNEL_API_VERSION, OperationKind, OperationSpec, Payload,
    PluginCapability, PluginCategory, PluginError, PluginManifest, PluginRequest, PluginResponse,
    PluginStream, PluginUiDefinition, async_trait,
    ui::{EditorState, EditorUpdate},
};

use crate::{
    config::{Broker, deadline, execution_error, queue_name},
    consumer,
    message::Publish,
    ui,
};

pub const PLUGIN_ID: &str = "sipa.rabbitmq";
pub const QUEUE_INFO: &str = "queue_info";
pub const PUBLISH: &str = "publish";
pub const CONSUME: &str = "consume";

pub struct RabbitMqPlugin;

#[async_trait]
impl ClientPlugin for RabbitMqPlugin {
    fn manifest(&self) -> PluginManifest {
        PluginManifest {
            id: PLUGIN_ID.into(),
            name: "RabbitMQ".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            description: "Inspect queues, publish messages and consume deliveries over AMQP 0-9-1"
                .into(),
            category: PluginCategory::Messaging,
            accent_color: "#ff6600".into(),
            capabilities: vec![
                PluginCapability::RequestResponse,
                PluginCapability::Streaming,
                PluginCapability::PubSub,
            ],
            kernel_api_version: KERNEL_API_VERSION,
            operations: vec![
                OperationSpec {
                    id: QUEUE_INFO.into(),
                    label: "Inspect queue".into(),
                    description:
                        "Show ready messages and active consumers without modifying the queue"
                            .into(),
                    kind: OperationKind::RequestResponse,
                    input_schema: ui::queue_schema(),
                },
                OperationSpec {
                    id: PUBLISH.into(),
                    label: "Publish message".into(),
                    description: "Publish to an exchange and wait for broker confirmation".into(),
                    kind: OperationKind::RequestResponse,
                    input_schema: ui::publish_schema(),
                },
                OperationSpec {
                    id: CONSUME.into(),
                    label: "Consume messages".into(),
                    description: "Preview or acknowledge deliveries from an existing queue".into(),
                    kind: OperationKind::Stream,
                    input_schema: ui::consume_schema(),
                },
            ],
        }
    }

    fn connection_schema(&self) -> FormSchema {
        ui::connection_schema()
    }

    fn ui_definition(&self) -> PluginUiDefinition {
        ui::definition()
    }

    async fn update_editor(&self, update: EditorUpdate) -> Result<EditorState, PluginError> {
        ui::update_editor(update)
    }

    async fn execute(&self, request: PluginRequest) -> Result<PluginResponse, PluginError> {
        match request.operation_id.as_str() {
            QUEUE_INFO => {
                let queue = queue_name(&request.params)?;
                let broker = Broker::parse(&request.connection)?;
                deadline(broker.timeout, inspect(broker, queue)).await
            }
            PUBLISH => {
                let message = Publish::parse(&request.params)?;
                let broker = Broker::parse(&request.connection)?;
                deadline(broker.timeout, publish(broker, message)).await
            }
            _ => Err(PluginError::UnsupportedOperation(request.operation_id)),
        }
    }

    async fn open_stream(&self, request: PluginRequest) -> Result<PluginStream, PluginError> {
        if request.operation_id != CONSUME {
            return Err(PluginError::UnsupportedOperation(request.operation_id));
        }
        consumer::open(request).await
    }
}

async fn inspect(broker: Broker, queue: ShortString) -> Result<PluginResponse, PluginError> {
    let started = Instant::now();
    let (_connection, channel) = broker.connect().await?;
    let info = channel
        .queue_declare(
            queue,
            QueueDeclareOptions::default().passive(),
            FieldTable::default(),
        )
        .await
        .map_err(execution_error)?;
    Ok(response(
        "Queue inspected".into(),
        true,
        [("queue".into(), info.name().to_string())].into(),
        json!({
            "queue": info.name(),
            "messages_ready": info.message_count(),
            "consumers": info.consumer_count(),
        }),
        started,
    ))
}

async fn publish(broker: Broker, message: Publish) -> Result<PluginResponse, PluginError> {
    let started = Instant::now();
    let (_connection, channel) = broker.connect().await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .map_err(execution_error)?;
    let confirmation = channel
        .basic_publish(
            message.exchange.clone(),
            message.routing_key.clone(),
            BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            &message.body,
            message.properties,
        )
        .await
        .map_err(execution_error)?
        .await
        .map_err(execution_error)?;
    let (status, ok) = publish_status(confirmation)?;
    Ok(response(
        status,
        ok,
        [
            ("exchange".into(), message.exchange.to_string()),
            ("routing_key".into(), message.routing_key.to_string()),
        ]
        .into(),
        json!({
            "exchange": message.exchange,
            "routing_key": message.routing_key,
            "body_bytes": message.body.len(),
            "published": ok,
        }),
        started,
    ))
}

fn publish_status(confirmation: Confirmation) -> Result<(String, bool), PluginError> {
    match confirmation {
        Confirmation::Ack(None) => Ok(("Message published".into(), true)),
        Confirmation::Ack(Some(returned)) | Confirmation::Nack(Some(returned)) => Ok((
            format!(
                "Message returned: {} {}",
                returned.reply_code, returned.reply_text
            ),
            false,
        )),
        Confirmation::Nack(None) => Ok(("Message rejected by RabbitMQ".into(), false)),
        Confirmation::NotRequested => Err(PluginError::ExecutionFailed(
            "RabbitMQ did not confirm the publish".into(),
        )),
    }
}

fn response(
    status: String,
    ok: bool,
    metadata: BTreeMap<String, String>,
    payload: Value,
    started: Instant,
) -> PluginResponse {
    PluginResponse {
        status,
        ok,
        metadata,
        size_bytes: payload.to_string().len(),
        payload: Payload::Json(payload),
        elapsed_ms: started.elapsed().as_millis() as u64,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lapin::message::{BasicReturnMessage, Delivery};

    #[test]
    fn an_ack_for_an_unroutable_message_is_not_success() {
        let returned = BasicReturnMessage {
            delivery: Delivery::mock(1, "".into(), "missing".into(), false, vec![]),
            reply_code: 312,
            reply_text: "NO_ROUTE".into(),
        };
        let (status, ok) = publish_status(Confirmation::Ack(Some(returned))).unwrap();
        assert!(!ok);
        assert!(status.contains("NO_ROUTE"));
        assert!(!publish_status(Confirmation::Nack(None)).unwrap().1);
        assert!(publish_status(Confirmation::NotRequested).is_err());
        assert!(publish_status(Confirmation::Ack(None)).unwrap().1);
    }
}
