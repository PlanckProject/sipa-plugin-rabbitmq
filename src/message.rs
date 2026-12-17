use base64::{Engine, engine::general_purpose::STANDARD};
use lapin::{
    BasicProperties,
    message::Delivery,
    types::{AMQPValue, FieldTable, ShortString},
};
use serde_json::{Value, json};
use sipa_plugin_sdk::{FieldValue, Payload, PluginError, StreamEvent, ValueMap};

use crate::{
    IPC_PAYLOAD_BUDGET,
    config::{flag, invalid, short_string, text},
};

pub struct Publish {
    pub exchange: ShortString,
    pub routing_key: ShortString,
    pub properties: BasicProperties,
    pub body: Vec<u8>,
}

impl Publish {
    pub fn parse(fields: &ValueMap) -> Result<Self, PluginError> {
        let exchange = short_string("Exchange", text(fields, "exchange", "")?)?;
        let routing_key = short_string("Routing key", text(fields, "routing_key", "")?)?;
        if exchange.is_empty() && routing_key.as_str().trim().is_empty() {
            return Err(invalid(
                "Use the queue name as the routing key for the default exchange",
            ));
        }
        let body = match (text(fields, "body_encoding", "text")?, fields.get("body")) {
            ("text" | "base64", None) => Vec::new(),
            ("text" | "base64", Some(FieldValue::Bytes(bytes))) => bytes.clone(),
            ("text", Some(FieldValue::Text(value))) => value.as_bytes().to_vec(),
            ("base64", Some(FieldValue::Text(value))) => STANDARD
                .decode(value.trim())
                .map_err(|_| invalid("The message body is not valid Base64"))?,
            ("text" | "base64", _) => return Err(invalid("The body must be text or bytes")),
            _ => return Err(invalid("Unknown message body encoding")),
        };

        let persistent = flag(fields, "persistent")?;
        let mut properties =
            BasicProperties::default().with_delivery_mode(if persistent { 2 } else { 1 });
        let content_type = text(fields, "content_type", "")?;
        if !content_type.is_empty() {
            properties = properties.with_content_type(short_string("Content type", content_type)?);
        }
        let correlation_id = text(fields, "correlation_id", "")?;
        if !correlation_id.is_empty() {
            properties =
                properties.with_correlation_id(short_string("Correlation ID", correlation_id)?);
        }
        let pairs = header_pairs(fields)?;
        if !pairs.is_empty() {
            let mut table = FieldTable::default();
            for (name, value) in pairs {
                let name = name.trim();
                if name.is_empty() {
                    return Err(invalid("Header names cannot be empty"));
                }
                if table.contains_key(name) {
                    return Err(invalid(format!("Duplicate header: {name}")));
                }
                table.insert(
                    short_string("Header name", name)?,
                    AMQPValue::LongString(value.as_str().into()),
                );
            }
            properties = properties.with_headers(table);
        }
        Ok(Self {
            exchange,
            routing_key,
            properties,
            body,
        })
    }
}

pub fn header_pairs(fields: &ValueMap) -> Result<&[(String, String)], PluginError> {
    match fields.get("headers") {
        None => Ok(&[]),
        Some(FieldValue::KeyValues(pairs)) => Ok(pairs),
        _ => Err(invalid("Headers must be key-value pairs")),
    }
}

pub fn delivery_event(queue: &str, delivery: &Delivery) -> Result<StreamEvent, PluginError> {
    let oversized = || {
        PluginError::ExecutionFailed(
            "Message exceeds Sipa's IPC limit. Stopping without acknowledging it.".into(),
        )
    };
    if delivery.data.len() > IPC_PAYLOAD_BUDGET {
        return Err(oversized());
    }
    let properties = &delivery.properties;
    let mut payload = json!({
        "queue": queue,
        "exchange": delivery.exchange,
        "routing_key": delivery.routing_key,
        "delivery_tag": delivery.delivery_tag,
        "redelivered": delivery.redelivered,
        "message_id": properties.message_id(),
        "correlation_id": properties.correlation_id(),
        "timestamp": properties.timestamp(),
        "content_type": properties.content_type(),
        "delivery_mode": properties.delivery_mode(),
        "headers": properties.headers().as_ref().map(display_headers).unwrap_or_default(),
        "body_bytes": delivery.data.len(),
    });
    payload["body"] = display_bytes(&delivery.data);
    let event = StreamEvent::Message {
        metadata: [
            ("queue".into(), queue.into()),
            ("exchange".into(), delivery.exchange.to_string()),
            ("routing_key".into(), delivery.routing_key.to_string()),
            ("delivery_tag".into(), delivery.delivery_tag.to_string()),
        ]
        .into(),
        payload: Payload::Json(payload),
    };
    let encoded =
        serde_json::to_vec(&event).map_err(|err| PluginError::Serialization(err.to_string()))?;
    if encoded.len() > IPC_PAYLOAD_BUDGET {
        return Err(oversized());
    }
    Ok(event)
}

fn display_headers(table: &FieldTable) -> serde_json::Map<String, Value> {
    table
        .into_iter()
        .map(|(name, value)| (name.to_string(), display_header(value)))
        .collect()
}

fn display_header(value: &AMQPValue) -> Value {
    match value {
        AMQPValue::Boolean(v) => (*v).into(),
        AMQPValue::ShortShortInt(v) => (*v).into(),
        AMQPValue::ShortShortUInt(v) => (*v).into(),
        AMQPValue::ShortInt(v) => (*v).into(),
        AMQPValue::ShortUInt(v) => (*v).into(),
        AMQPValue::LongInt(v) => (*v).into(),
        AMQPValue::LongUInt(v) => (*v).into(),
        AMQPValue::LongLongInt(v) => (*v).into(),
        AMQPValue::Timestamp(v) => (*v).into(),
        AMQPValue::Float(v) => (*v).into(),
        AMQPValue::Double(v) => (*v).into(),
        AMQPValue::DecimalValue(v) => {
            (f64::from(v.value.cast_signed()) / 10_f64.powi(i32::from(v.scale))).into()
        }
        AMQPValue::ShortString(v) => v.as_str().into(),
        AMQPValue::LongString(bytes) => display_bytes(bytes.as_bytes()),
        AMQPValue::ByteArray(bytes) => display_bytes(bytes.as_slice()),
        AMQPValue::FieldTable(table) => Value::Object(display_headers(table)),
        AMQPValue::FieldArray(array) => {
            Value::Array(array.into_iter().map(display_header).collect())
        }
        AMQPValue::Void => Value::Null,
    }
}

fn display_bytes(bytes: &[u8]) -> Value {
    match std::str::from_utf8(bytes) {
        Ok(text) => Value::String(text.into()),
        Err(_) => json!({ "encoding": "base64", "data": STANDARD.encode(bytes) }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_body_and_headers_round_trip_through_amqp() {
        let fields = ValueMap::from([
            ("routing_key".into(), FieldValue::Text("orders".into())),
            ("body_encoding".into(), FieldValue::Text("base64".into())),
            ("body".into(), FieldValue::Text("AP8=".into())),
            ("persistent".into(), FieldValue::Boolean(true)),
            (
                "headers".into(),
                FieldValue::KeyValues(vec![("source".into(), "web".into())]),
            ),
        ]);
        let message = Publish::parse(&fields).unwrap();
        assert_eq!(message.body, [0, 255]);
        let mut delivery =
            Delivery::mock(1, message.exchange, message.routing_key, true, message.body);
        delivery.properties = message.properties;
        let StreamEvent::Message {
            payload: Payload::Json(payload),
            ..
        } = delivery_event("orders", &delivery).unwrap()
        else {
            panic!("expected a message")
        };
        assert_eq!(
            payload["body"],
            json!({"encoding": "base64", "data": "AP8="})
        );
        assert_eq!(payload["headers"]["source"], "web");
        assert_eq!(payload["delivery_mode"], 2);
        assert_eq!(payload["redelivered"], true);
    }

    #[test]
    fn broker_headers_preserve_nested_json_scalars() {
        let mut death = FieldTable::default();
        death.insert("count".into(), AMQPValue::LongLongInt(3));
        death.insert("time".into(), AMQPValue::Timestamp(1720000000));
        let mut headers = FieldTable::default();
        headers.insert("retry".into(), AMQPValue::Boolean(true));
        headers.insert(
            "x-death".into(),
            AMQPValue::FieldArray(vec![AMQPValue::FieldTable(death)].into()),
        );
        assert_eq!(
            Value::Object(display_headers(&headers)),
            json!({"retry": true, "x-death": [{"count": 3, "time": 1720000000}]}),
        );
    }

    #[test]
    fn rejects_invalid_routes_encodings_and_headers_before_publishing() {
        let mut fields = ValueMap::new();
        assert!(Publish::parse(&fields).is_err());
        fields.insert("exchange".into(), FieldValue::Text("amq.fanout".into()));
        assert!(Publish::parse(&fields).is_ok());
        fields.insert("body_encoding".into(), FieldValue::Text("base64".into()));
        fields.insert("body".into(), FieldValue::Text("not base64!".into()));
        assert!(Publish::parse(&fields).is_err());
        fields.remove("body");
        for names in [vec![" "], vec!["x", " x "], vec!["bad\0name"]] {
            let pairs = names
                .into_iter()
                .map(|name| (name.into(), String::new()))
                .collect();
            fields.insert("headers".into(), FieldValue::KeyValues(pairs));
            assert!(Publish::parse(&fields).is_err());
        }
    }

    #[test]
    fn escaped_body_cannot_overflow_the_stream_frame() {
        let delivery = Delivery::mock(1, "".into(), "q".into(), false, vec![0; 1_500_000]);
        assert!(matches!(
            delivery_event("q", &delivery),
            Err(PluginError::ExecutionFailed(_))
        ));
    }
}
