mod config;
mod consumer;
mod message;
mod rabbitmq;
#[path = "../ui/mod.rs"]
mod ui;

const IPC_FRAME_BYTES: usize = 8 * 1024 * 1024;
const IPC_PAYLOAD_BUDGET: usize = IPC_FRAME_BYTES - 1024;

#[tokio::main]
async fn main() -> Result<(), sipa_plugin_sdk::PluginError> {
    sipa_plugin_sdk::serve_stdio(rabbitmq::RabbitMqPlugin).await
}
