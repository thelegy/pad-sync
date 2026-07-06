#[tokio::main]
async fn main() -> anyhow::Result<()> {
    pad_sync::run().await
}
