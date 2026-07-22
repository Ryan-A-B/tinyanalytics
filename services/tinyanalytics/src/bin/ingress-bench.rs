fn main() {
    if let Err(error) = tinyanalytics::run_benchmarks() {
        eprintln!("benchmark failed: {error}");
        std::process::exit(1);
    }
}
