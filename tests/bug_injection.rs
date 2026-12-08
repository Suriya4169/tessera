use tessera::raft::bugs::BugFlags;
use tessera::sim::runner::{fuzz_seeds, run_seed, SimScenarioConfig};

#[test]
fn clean_raft_passes_100_fuzzed_seeds() {
    let cfg = SimScenarioConfig::default();
    let report = fuzz_seeds(1, 100, 4, &cfg, false);
    assert_eq!(
        report.failed, 0,
        "clean Raft failed on seed {:?}: {:?}",
        report.first_failure_seed, report.first_failure_reason
    );
}

#[test]
fn bug_injection_catches_all_planted_bugs() {
    for &bug_name in BugFlags::all_names() {
        let mut cfg = SimScenarioConfig::default();
        cfg.bugs = BugFlags::from_name(bug_name).unwrap();
        cfg.num_nodes = if bug_name == "commit-prev-term" { 5 } else { 3 };
        cfg.num_ops = 45;
        cfg.num_faults = 12;

        let report = fuzz_seeds(1, 2000, 4, &cfg, true);
        assert!(
            report.failed > 0,
            "Bug '{bug_name}' was NOT caught within 2000 seeds!"
        );
        println!(
            "[bug-injection] caught '{bug_name}' in {:?} seeds (seed {:?}): {:?}",
            report.seeds_to_first_failure,
            report.first_failure_seed,
            report.first_failure_reason
        );

        let failing_seed = report.first_failure_seed.unwrap();
        // Verify deterministic reproduction of the exact failing seed
        let r1 = run_seed(failing_seed, &cfg);
        let r2 = run_seed(failing_seed, &cfg);
        assert!(!r1.passed);
        assert_eq!(r1.failure_reason, r2.failure_reason);
        assert_eq!(r1.trace.entries, r2.trace.entries);
    }
}
