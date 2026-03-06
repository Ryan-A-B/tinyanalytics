#[tokio::main]
async fn main() {
    if let Err(error_message) = tinyanalytics::run_from_cli().await {
        eprintln!("{error_message}");
        std::process::exit(1);
    }
}
