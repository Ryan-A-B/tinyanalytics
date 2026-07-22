use crate::supervisor;
use crate::storage;

pub fn run_benchmarks() -> Result<(), String> {
    let iterations = 99_000usize;
    let nanos = storage::benchmark_session_acceptance(iterations)?;
    report("session acceptance", iterations, nanos);

    let spill_iterations = 100usize;
    let nanos = storage::benchmark_spill(spill_iterations)?;
    report("spill", spill_iterations, nanos);
    let bytes = spill_iterations as f64 * 256.0 * 1024.0;
    println!("spill throughput: {:.2} MiB/s", bytes / (nanos as f64 / 1e9) / (1024.0 * 1024.0));

    supervisor::run_routing_benchmark(iterations)?;
    Ok(())
}

pub(crate) fn report(name: &str, operations: usize, nanos: u128) {
    let ns_per_op = nanos as f64 / operations as f64;
    println!("{name}: {ns_per_op:.2} ns/op, {:.2} ops/s", 1e9 / ns_per_op);
}
