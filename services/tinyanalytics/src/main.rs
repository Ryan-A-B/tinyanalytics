#[tokio::main]
async fn main() {
    tinyanalytics::run_from_env().await;
}
