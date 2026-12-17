# Sipa RabbitMQ plugin

Connect to RabbitMQ over AMQP 0-9-1. The plugin uses existing queues, exchanges and bindings; it does not need the RabbitMQ management API.

Enter the broker hostname or IP address, not a URL. In **Connection**, use the literal virtual host (default `/`) and leave the port blank for AMQP (5672) or TLS (5671). TLS uses the platform trust store. The timeout covers connection setup, individual operations and the preview window, not time spent waiting for messages in continuous mode.

Enter the username and password in **Auth**. Use TLS to protect credentials in transit. Password masking does not encrypt saved requests or history.

## Operations

- **Inspect queue** returns the number of ready messages and active consumers without creating a queue or fetching messages.
- **Publish message** sends UTF-8 text or Base64-decoded bytes with optional headers, content type, correlation ID and persistent delivery. For direct delivery, leave the exchange empty and use the queue name as the routing key. Publishing waits for a broker confirmation and reports unroutable messages as failures.
- **Consume messages** defaults to **Preview**. It holds deliveries without acknowledging them and disconnects at the prefetch count (1-64, default 10) or the timeout (default 10 seconds), whichever comes first. RabbitMQ normally requeues unacknowledged deliveries; redelivery limits and auto-delete policies still apply. Preview is not a read-only operation.

For continuous consumption, enable **Acknowledge and remove messages**, click **Connect**, then send `START` in the output panel within 60 seconds. The plugin does not subscribe until it receives confirmation from the connected session. Deliveries are acknowledged when queued for plugin output, not when displayed by Sipa. Non-UTF-8 bodies are shown as Base64. A delivery too large for Sipa's IPC frame stops the subscription without acknowledging that message.

## Build and install

With the Sipa SDK at `../../core/crates/sipa-plugin-sdk`, run `cargo build --release --locked` from this checkout. Copy the release executable and a `plugin.toml` like the following to `~/.sipa/plugins/sipa.rabbitmq/0.1.1/`. On non-Windows systems, omit `.exe`.

```toml
id = "sipa.rabbitmq"
version = "0.1.1"
binary = "sipa-plugin-rabbitmq.exe"
kernel_api_version = 1
sha256 = "<SHA-256 of the executable>"
```

Restart Sipa and open a RabbitMQ request.
