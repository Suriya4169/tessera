use tessera::devx::debugger::TimeTravelDebugger;
use tessera::devx::minimizer::minimize_seed;
use tessera::devx::triage::triage_failures;
use tessera::raft::bugs::BugFlags;
use tessera::sim::runner::{fuzz_seeds, SimScenarioConfig};

#[test]
fn minimizer_shrinks_failing_seed_and_debugger_steps_and_exports_html() {
    let mut cfg = SimScenarioConfig::default();
    cfg.bugs = BugFlags::from_name("skip-fsync").unwrap();
    cfg.num_ops = 45;
    cfg.num_faults = 12;

    let report = fuzz_seeds(1, 50, 4, &cfg, true);
    let failing_seed = report
        .first_failure_seed
        .expect("should find a failing seed for skip-fsync");

    let min_res = minimize_seed(failing_seed, &cfg).expect("failing seed should minimize");
    assert!(!min_res.outcome.passed);
    assert!(
        min_res.minimal_faults.len() <= min_res.original_faults,
        "faults should shrink or stay <= original"
    );
    assert!(
        min_res.minimal_ops.len() <= min_res.original_ops,
        "ops should shrink or stay <= original"
    );

    // Test time-travel debugger stepping forward/backward & HTML export
    let mut dbg = TimeTravelDebugger::from_seed(failing_seed, cfg);
    assert!(!dbg.trace.entries.is_empty());
    dbg.step_forward(10);
    assert_eq!(dbg.cursor, 10);
    dbg.step_backward(4);
    assert_eq!(dbg.cursor, 6);
    assert!(dbg.inspect_node(Some(1)).contains("n1:"));
    let html = dbg.trace.export_html();
    assert!(html.contains("Tessera Deterministic Simulation Timeline"));

    // Test AI triage clustering
    let clusters = triage_failures(&[min_res]);
    assert_eq!(clusters.len(), 1);
    assert!(clusters[0].suggestion.contains("Not source of truth"));
}
