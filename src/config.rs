use std::{future::Future, net::Ipv6Addr, time::Duration};

use lapin::{
    Channel, Connection, ConnectionProperties, ErrorKind,
    types::ShortString,
    uri::{AMQPAuthority, AMQPQueryString, AMQPScheme, AMQPUri, AMQPUserInfo},
};
use sipa_plugin_sdk::{FieldValue, PluginError, ValueMap};

pub const DEFAULT_HOST: &str = "localhost";
pub const DEFAULT_VHOST: &str = "/";
pub const DEFAULT_USER: &str = "guest";
pub const DEFAULT_TIMEOUT_MS: u16 = 10_000;
pub const DEFAULT_PREFETCH: u16 = 10;
pub const MAX_PREFETCH: u16 = 64;

pub struct Broker {
    uri: AMQPUri,
    pub timeout: Duration,
}

impl Broker {
    pub fn parse(fields: &ValueMap) -> Result<Self, PluginError> {
        let host = text(fields, "host", DEFAULT_HOST)?.trim();
        if host.is_empty()
            || host.chars().any(|c| c.is_whitespace() || c.is_control())
            || host.contains(['/', '\\', '@', '?', '#', '[', ']'])
            || (host.contains(':') && host.parse::<Ipv6Addr>().is_err())
        {
            return Err(invalid(
                "Enter a broker hostname or IP address without a scheme or port",
            ));
        }
        let scheme = if flag(fields, "tls")? {
            AMQPScheme::AMQPS
        } else {
            AMQPScheme::AMQP
        };
        let port = number(fields, "port", scheme.default_port(), u16::MAX)?;
        let timeout_ms = number(fields, "timeout_ms", DEFAULT_TIMEOUT_MS, 60_000)?;
        let vhost = text(fields, "vhost", DEFAULT_VHOST)?;
        short_string("Virtual host", vhost)?;
        let username = text(fields, "username", DEFAULT_USER)?;
        let password = text(fields, "password", "")?;
        if username.trim().is_empty() || password.is_empty() {
            return Err(invalid("Enter a username and password on the Auth tab"));
        }
        if username.contains('\0') || password.contains('\0') {
            return Err(invalid("RabbitMQ credentials cannot contain NUL"));
        }

        Ok(Self {
            uri: AMQPUri {
                scheme,
                authority: AMQPAuthority {
                    host: host.into(),
                    port,
                    userinfo: AMQPUserInfo {
                        username: username.into(),
                        password: password.into(),
                    },
                },
                vhost: vhost.into(),
                query: AMQPQueryString {
                    connection_timeout: Some(timeout_ms.into()),
                    ..Default::default()
                },
            },
            timeout: Duration::from_millis(timeout_ms.into()),
        })
    }

    pub async fn connect(self) -> Result<(Connection, Channel), PluginError> {
        let properties = ConnectionProperties::default().with_connection_name("Sipa".into());
        let connection = Connection::connect_uri(self.uri, properties)
            .await
            .map_err(|err| match err.kind() {
                ErrorKind::IOError(io) if io.kind() == std::io::ErrorKind::TimedOut => {
                    PluginError::Timeout("RabbitMQ connection timed out".into())
                }
                ErrorKind::ProtocolError(reason) => {
                    let hint = match reason.get_id() {
                        403 => "Check the username and password.",
                        530 => "Check the virtual host name and access permissions.",
                        _ => "Check the broker's connection settings.",
                    };
                    PluginError::ConnectionFailed(format!(
                        "RabbitMQ rejected the connection (AMQP {}). {hint}",
                        reason.get_id()
                    ))
                }
                _ => PluginError::ConnectionFailed(format!(
                    "Could not connect to RabbitMQ. Check the host, port and TLS settings: {}",
                    error_text(&err)
                )),
            })?;
        let channel = connection.create_channel().await.map_err(execution_error)?;
        Ok((connection, channel))
    }
}

fn error_text(error: &lapin::Error) -> String {
    match error.kind() {
        ErrorKind::AuthProviderError(_) => "Authentication failed".into(),
        ErrorKind::ProtocolError(reason) => {
            format!("AMQP {}: {}", reason.get_id(), reason.get_message())
        }
        ErrorKind::IOError(io) => io.kind().to_string(),
        ErrorKind::ParsingError(_) => "Invalid AMQP frame".into(),
        _ => error.to_string(),
    }
}

pub fn execution_error(error: lapin::Error) -> PluginError {
    PluginError::ExecutionFailed(error_text(&error))
}

pub async fn deadline<T>(
    duration: Duration,
    call: impl Future<Output = Result<T, PluginError>>,
) -> Result<T, PluginError> {
    tokio::time::timeout(duration, call)
        .await
        .map_err(|_| PluginError::Timeout("RabbitMQ operation timed out".into()))?
}

pub fn invalid(message: impl Into<String>) -> PluginError {
    PluginError::InvalidInput(message.into())
}

pub fn text<'a>(fields: &'a ValueMap, key: &str, default: &'a str) -> Result<&'a str, PluginError> {
    match fields.get(key) {
        None => Ok(default),
        Some(FieldValue::Text(value)) => Ok(value),
        _ => Err(invalid(format!("{key} must be text"))),
    }
}

pub fn flag(fields: &ValueMap, key: &str) -> Result<bool, PluginError> {
    match fields.get(key) {
        None => Ok(false),
        Some(FieldValue::Boolean(value)) => Ok(*value),
        _ => Err(invalid(format!("{key} must be a boolean"))),
    }
}

pub fn number(fields: &ValueMap, key: &str, default: u16, max: u16) -> Result<u16, PluginError> {
    match fields.get(key) {
        None => return Ok(default),
        Some(FieldValue::Number(n)) if n.fract() == 0.0 && (1.0..=f64::from(max)).contains(n) => {
            Some(*n as u16)
        }
        Some(FieldValue::Text(value)) => value.trim().parse::<u16>().ok(),
        _ => None,
    }
    .filter(|n| (1..=max).contains(n))
    .ok_or_else(|| invalid(format!("{key} must be a whole number between 1 and {max}")))
}

pub fn short_string(label: &str, value: &str) -> Result<ShortString, PluginError> {
    if value.contains('\0') {
        return Err(invalid(format!("{label} cannot contain NUL")));
    }
    ShortString::try_new(value).map_err(|_| invalid(format!("{label} cannot exceed 255 bytes")))
}

pub fn queue_name(fields: &ValueMap) -> Result<ShortString, PluginError> {
    let name = text(fields, "queue", "")?;
    if name.trim().is_empty() {
        return Err(invalid("Enter an existing queue name"));
    }
    short_string("Queue name", name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_defaults_to_amqps_and_keeps_literal_credentials_and_vhost() {
        let mut fields = ValueMap::from([
            ("tls".into(), FieldValue::Boolean(true)),
            ("vhost".into(), FieldValue::Text("orders/eu%2F".into())),
            ("password".into(), FieldValue::Text(" a:/@?# ".into())),
        ]);
        let uri = Broker::parse(&fields).unwrap().uri;
        assert_eq!(uri.scheme, AMQPScheme::AMQPS);
        assert_eq!(uri.authority.port, 5671);
        assert_eq!(uri.authority.userinfo.password, " a:/@?# ");
        assert_eq!(uri.vhost, "orders/eu%2F");
        fields.insert("port".into(), FieldValue::Text("5678".into()));
        assert_eq!(Broker::parse(&fields).unwrap().uri.authority.port, 5678);
    }

    #[test]
    fn invalid_settings_never_fall_back_to_a_different_broker() {
        for (key, value) in [
            ("host", FieldValue::Text("amqp://localhost".into())),
            ("port", FieldValue::Number(65536.0)),
            ("port", FieldValue::Number(1.5)),
            ("timeout_ms", FieldValue::Text("0".into())),
            ("tls", FieldValue::Text("true".into())),
            ("vhost", FieldValue::Text("x".repeat(256))),
        ] {
            let fields = ValueMap::from([
                ("password".into(), FieldValue::Text("test".into())),
                (key.into(), value),
            ]);
            assert!(matches!(
                Broker::parse(&fields),
                Err(PluginError::InvalidInput(_))
            ));
        }
    }
}
