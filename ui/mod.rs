use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sipa_plugin_sdk::{
    CodeFormat, FieldSpec, FieldType, FieldValue, FormSchema, PluginError, PluginRequest,
    PluginUiDefinition, SelectOption, ValueMap,
    ui::{EditorState, EditorUpdate, InteractiveEditor, editor_rows},
};

use crate::{
    IPC_PAYLOAD_BUDGET,
    config::{
        DEFAULT_HOST, DEFAULT_PREFETCH, DEFAULT_TIMEOUT_MS, DEFAULT_USER, DEFAULT_VHOST, flag,
        invalid, text,
    },
    message::header_pairs,
    rabbitmq::{CONSUME, PLUGIN_ID, PUBLISH, QUEUE_INFO},
};

pub fn definition() -> PluginUiDefinition {
    PluginUiDefinition::slint(
        PLUGIN_ID,
        "RabbitMqPluginView",
        include_str!("rabbitmq_view.slint"),
    )
    .with_interactive_editor(InteractiveEditor {
        assets: [
            (
                "icons/plus.svg".into(),
                include_str!("icons/plus.svg").into(),
            ),
            (
                "icons/save.svg".into(),
                include_str!("icons/save.svg").into(),
            ),
            (
                "icons/send.svg".into(),
                include_str!("icons/send.svg").into(),
            ),
            (
                "icons/trash.svg".into(),
                include_str!("icons/trash.svg").into(),
            ),
        ]
        .into(),
        display_order: 5,
        details_label: "Metadata".into(),
        count_details: false,
        dump_note: "RabbitMQ metadata and decoded message payload".into(),
    })
}

pub fn update_editor(update: EditorUpdate) -> Result<EditorState, PluginError> {
    let saved_headers = header_pairs(&update.request.params)?;
    let mut headers = update.resolve(|_| saved_headers.to_vec())?;
    let mut request = update.request;
    if let Some(event) = update.event {
        match (event.name.as_str(), event.args.as_slice()) {
            ("operation-changed", [Value::String(operation)]) => {
                request.operation_id = operation.clone();
            }
            ("field-changed", [Value::String(key), Value::String(value)]) => {
                edit_field(&mut request, key, value)?;
            }
            ("tls-changed", [Value::Bool(checked)]) => {
                request
                    .connection
                    .insert("tls".into(), FieldValue::Boolean(*checked));
            }
            ("persistent-changed", [Value::Bool(checked)]) => {
                request
                    .params
                    .insert("persistent".into(), FieldValue::Boolean(*checked));
            }
            ("acknowledge-changed", [Value::Bool(checked)]) => {
                request
                    .params
                    .insert("acknowledge".into(), FieldValue::Boolean(*checked));
            }
            ("add-header", [])
            | ("remove-header", [Value::Number(_)])
            | ("update-header-key" | "update-header-value", [Value::Number(_), Value::String(_)]) =>
            {
                event.edit_pairs(&mut headers);
                let pairs = headers
                    .iter()
                    .filter(|(name, value)| !name.is_empty() || !value.is_empty())
                    .cloned()
                    .collect();
                request
                    .params
                    .insert("headers".into(), FieldValue::KeyValues(pairs));
            }
            _ => return Err(invalid("Invalid RabbitMQ editor event")),
        }
    }
    if !matches!(
        request.operation_id.as_str(),
        QUEUE_INFO | PUBLISH | CONSUME
    ) {
        return Err(PluginError::UnsupportedOperation(request.operation_id));
    }
    let connection = &request.connection;
    let params = &request.params;
    let encoding = if matches!(params.get("body"), Some(FieldValue::Bytes(_))) {
        "base64"
    } else {
        text(params, "body_encoding", "text")?
    };
    let properties = json!({
        "operation": request.operation_id,
        "host": text(connection, "host", DEFAULT_HOST)?,
        "port": number_text(connection, "port", "")?,
        "vhost": text(connection, "vhost", DEFAULT_VHOST)?,
        "timeout-ms": number_text(connection, "timeout_ms", DEFAULT_TIMEOUT_MS)?,
        "tls": flag(connection, "tls")?,
        "username": text(connection, "username", DEFAULT_USER)?,
        "password": text(connection, "password", "")?,
        "queue": text(params, "queue", "")?,
        "prefetch": number_text(params, "prefetch", DEFAULT_PREFETCH)?,
        "acknowledge": flag(params, "acknowledge")?,
        "exchange": text(params, "exchange", "")?,
        "routing-key": text(params, "routing_key", "")?,
        "body-encoding": encoding,
        "content-type": text(params, "content_type", "")?,
        "correlation-id": text(params, "correlation_id", "")?,
        "persistent": flag(params, "persistent")?,
        "headers": editor_rows(&headers),
    });
    let mut state = EditorState::new(request, headers, properties)?;
    let size = serde_json::to_vec(&state)
        .map_err(|err| PluginError::Serialization(err.to_string()))?
        .len();
    let remaining = IPC_PAYLOAD_BUDGET
        .checked_sub(size)
        .ok_or_else(|| invalid("This request is too large for the RabbitMQ editor"))?;
    const MAX_JSON_BYTES_PER_CHAR: usize = 6;
    const HEADER_COPIES_IN_STATE: usize = 3;
    const NEW_FIELD_OVERHEAD: usize = 128;
    let field_limit = remaining.saturating_sub(NEW_FIELD_OVERHEAD)
        / (MAX_JSON_BYTES_PER_CHAR * HEADER_COPIES_IN_STATE);
    let body_limit = (remaining / MAX_JSON_BYTES_PER_CHAR).min(1024 * 1024);
    let mut body = match state.request.params.get("body") {
        None => String::new(),
        Some(FieldValue::Text(value)) => value.clone(),
        Some(FieldValue::Bytes(value)) => STANDARD.encode(value),
        _ => return Err(invalid("The body must be text or bytes")),
    };
    let mut large_body_bytes = 0;
    if body.chars().count() > body_limit {
        large_body_bytes = body.len();
        body = String::new();
    }
    state
        .properties
        .insert("field-limit".into(), json!(field_limit));
    state
        .properties
        .insert("body-limit".into(), json!(body_limit));
    state
        .properties
        .insert("large-body-bytes".into(), json!(large_body_bytes));
    state
        .properties
        .insert("message-body".into(), Value::String(body));
    Ok(state)
}

fn edit_field(request: &mut PluginRequest, key: &str, value: &str) -> Result<(), PluginError> {
    let fields = match key {
        "host" | "port" | "vhost" | "timeout_ms" | "username" | "password" => {
            &mut request.connection
        }
        "queue" | "prefetch" | "exchange" | "routing_key" | "body_encoding" | "body"
        | "content_type" | "correlation_id" => &mut request.params,
        _ => return Err(invalid("Unknown RabbitMQ editor field")),
    };
    if key == "port" && value.is_empty() {
        fields.remove(key);
        return Ok(());
    }
    if let Some(FieldValue::Bytes(bytes)) = fields.get("body") {
        match key {
            "body" => {
                fields.insert("body_encoding".into(), FieldValue::Text("base64".into()));
            }
            "body_encoding" => {
                fields.insert("body".into(), FieldValue::Text(STANDARD.encode(bytes)));
            }
            _ => {}
        }
    }
    let field = if matches!(key, "port" | "timeout_ms" | "prefetch") {
        match value.parse::<u16>() {
            Ok(n) => FieldValue::Number(n.into()),
            Err(_) => FieldValue::Text(value.into()),
        }
    } else {
        FieldValue::Text(value.into())
    };
    fields.insert(key.into(), field);
    Ok(())
}

fn number_text(
    fields: &ValueMap,
    key: &str,
    default: impl ToString,
) -> Result<String, PluginError> {
    match fields.get(key) {
        None => Ok(default.to_string()),
        Some(FieldValue::Text(value)) => Ok(value.clone()),
        Some(FieldValue::Number(value)) => Ok(value.to_string()),
        _ => Err(invalid(format!("{key} must be a number"))),
    }
}

pub fn connection_schema() -> FormSchema {
    FormSchema::new(vec![
        FieldSpec::new("host", "Broker host", FieldType::Text)
            .required()
            .with_default(FieldValue::Text(DEFAULT_HOST.into())),
        FieldSpec::new("port", "Port", FieldType::Number)
            .with_help("Leave blank for 5672 (AMQP) or 5671 (TLS)"),
        FieldSpec::new("vhost", "Virtual host", FieldType::Text)
            .with_default(FieldValue::Text(DEFAULT_VHOST.into())),
        FieldSpec::new("tls", "Use TLS", FieldType::Boolean)
            .with_default(FieldValue::Boolean(false)),
        FieldSpec::new("username", "Username", FieldType::Text)
            .required()
            .with_default(FieldValue::Text(DEFAULT_USER.into())),
        FieldSpec::new("password", "Password", FieldType::Secret).required(),
        FieldSpec::new("timeout_ms", "Request timeout (ms)", FieldType::Number)
            .with_default(FieldValue::Number(DEFAULT_TIMEOUT_MS.into())),
    ])
}

pub fn queue_schema() -> FormSchema {
    FormSchema::new(vec![
        FieldSpec::new("queue", "Queue", FieldType::Text).required(),
    ])
}

pub fn consume_schema() -> FormSchema {
    let mut schema = queue_schema();
    schema.fields.extend([
        FieldSpec::new("prefetch", "Prefetch", FieldType::Number)
            .with_default(FieldValue::Number(DEFAULT_PREFETCH.into())),
        FieldSpec::new(
            "acknowledge",
            "Acknowledge and remove messages",
            FieldType::Boolean,
        )
        .with_default(FieldValue::Boolean(false)),
    ]);
    schema
}

pub fn publish_schema() -> FormSchema {
    FormSchema::new(vec![
        FieldSpec::new("exchange", "Exchange", FieldType::Text)
            .with_placeholder("Default exchange"),
        FieldSpec::new("routing_key", "Routing key", FieldType::Text)
            .with_help("Use the queue name for the default exchange"),
        FieldSpec::new(
            "body_encoding",
            "Body encoding",
            FieldType::Select {
                options: vec![
                    SelectOption::new("text", "UTF-8"),
                    SelectOption::new("base64", "Base64"),
                ],
            },
        )
        .with_default(FieldValue::Text("text".into())),
        FieldSpec::new(
            "body",
            "Message body",
            FieldType::CodeEditor {
                format: CodeFormat::PlainText,
            },
        ),
        FieldSpec::new("content_type", "Content type", FieldType::Text),
        FieldSpec::new("correlation_id", "Correlation ID", FieldType::Text),
        FieldSpec::new("persistent", "Persistent delivery", FieldType::Boolean)
            .with_default(FieldValue::Boolean(false)),
        FieldSpec::new("headers", "Message headers", FieldType::KeyValueList),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::IPC_FRAME_BYTES;
    use sipa_plugin_sdk::{IpcEnvelope, ui::EditorEvent};

    fn mount(request: PluginRequest) -> EditorState {
        update_editor(EditorUpdate {
            request,
            draft: None,
            event: None,
        })
        .unwrap()
    }

    fn edit(state: EditorState, name: &str, args: Vec<Value>) -> EditorState {
        update_editor(EditorUpdate {
            request: state.request,
            draft: Some(state.draft),
            event: Some(EditorEvent {
                name: name.into(),
                args,
            }),
        })
        .unwrap()
    }

    #[test]
    fn switching_and_reopening_preserves_typed_settings_and_header_drafts() {
        let state = mount(PluginRequest::new(PUBLISH));
        let state = edit(state, "add-header", vec![]);
        assert_eq!(
            state.request.params["headers"],
            FieldValue::KeyValues(vec![])
        );
        let state = edit(state, "operation-changed", vec![json!(CONSUME)]);
        let state = edit(
            state,
            "field-changed",
            vec![json!("queue"), json!("orders")],
        );
        let state = edit(state, "field-changed", vec![json!("prefetch"), json!("8")]);
        let state = edit(state, "tls-changed", vec![json!(true)]);
        let state = edit(state, "operation-changed", vec![json!(PUBLISH)]);
        let state = edit(state, "update-header-key", vec![json!(0), json!("origin")]);
        let state = edit(state, "update-header-value", vec![json!(0), json!("web")]);
        let reopened = mount(state.request);
        assert_eq!(
            reopened.properties["headers"],
            json!([{"key":"origin", "value":"web"}])
        );
        assert_eq!(reopened.properties["queue"], "orders");
        assert_eq!(reopened.request.params["prefetch"], FieldValue::Number(8.0));
        assert_eq!(
            reopened.request.connection["tls"],
            FieldValue::Boolean(true)
        );
        assert_eq!(reopened.properties["acknowledge"], false);
    }

    #[test]
    fn a_saved_binary_body_remains_binary_after_a_base64_edit() {
        let mut request = PluginRequest::new(PUBLISH);
        request
            .params
            .insert("body".into(), FieldValue::Bytes(vec![0, 255]));
        let state = mount(request);
        assert_eq!(state.properties["message-body"], "AP8=");
        let state = edit(state, "field-changed", vec![json!("body"), json!("AA==")]);
        assert_eq!(
            state.request.params["body_encoding"].as_str(),
            Some("base64")
        );
    }

    #[test]
    fn large_bodies_are_preserved_until_explicitly_cleared() {
        let mut request = PluginRequest::new(PUBLISH);
        let body = "\u{1}".repeat(800_000);
        request
            .params
            .insert("body".into(), FieldValue::Text(body.clone()));
        let state = edit(
            mount(request),
            "field-changed",
            vec![json!("routing_key"), json!("q")],
        );
        assert_eq!(state.properties["message-body"], "");
        assert_eq!(state.request.params["body"].as_str(), Some(body.as_str()));
        assert!(serde_json::to_vec(&state).unwrap().len() < IPC_PAYLOAD_BUDGET);
        let state = edit(state, "field-changed", vec![json!("body"), json!("")]);
        assert_eq!(state.properties["large-body-bytes"], 0);
        assert_eq!(state.request.params["body"].as_str(), Some(""));
    }

    #[test]
    fn a_maximum_escaped_header_fits_both_frames_with_a_large_saved_body() {
        let mut request = PluginRequest::new(PUBLISH);
        request
            .params
            .insert("body".into(), FieldValue::Text("\u{1}".repeat(1_300_000)));
        let state = edit(mount(request), "add-header", vec![]);
        let limit: usize = serde_json::from_value(state.properties["field-limit"].clone()).unwrap();
        assert!(limit > 0);
        let update = EditorUpdate {
            request: state.request,
            draft: Some(state.draft),
            event: Some(EditorEvent {
                name: "update-header-value".into(),
                args: vec![json!(0), json!("\u{1}".repeat(limit))],
            }),
        };
        let incoming = IpcEnvelope::UpdateEditor {
            request_id: Default::default(),
            update: update.clone(),
        };
        assert!(serde_json::to_vec(&incoming).unwrap().len() < IPC_FRAME_BYTES);
        let outgoing = IpcEnvelope::EditorUpdated {
            request_id: Default::default(),
            result: Ok(update_editor(update).unwrap()),
        };
        assert!(serde_json::to_vec(&outgoing).unwrap().len() < IPC_FRAME_BYTES);
    }
}
