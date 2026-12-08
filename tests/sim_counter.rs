use tessera::env::sim::{DiskFaultConfig, SimDisk, SimRng};
use tessera::env::Disk;
use tessera::sim::faults::{FaultAction, FaultConfig, ScheduledFault};
use tessera::toy::run_toy_sim;

#[test]
fn toy_counter_bit_for_bit_reproducible() {
    let faults = vec![
        ScheduledFault {
            at_ns: 35_000_000,
            action: FaultAction::PartitionLink { from: 1, to: 2 },
        },
        ScheduledFault {
            at_ns: 55_000_000,
            action: FaultAction::CrashNode { node: 2 },
        },
        ScheduledFault {
            at_ns: 95_000_000,
            action: FaultAction::RestartNode { node: 2 },
        },
        ScheduledFault {
            at_ns: 110_000_000,
            action: FaultAction::HealLink { from: 1, to: 2 },
        },
        ScheduledFault {
            at_ns: 120_000_000,
            action: FaultAction::SetClockSkew {
                node: 3,
                skew_ns: -12_000_000,
            },
        },
    ];

    let (trace1, totals1) = run_toy_sim(42, 3, FaultConfig::default(), faults.clone(), 20);
    let (trace2, totals2) = run_toy_sim(42, 3, FaultConfig::default(), faults, 20);

    assert_eq!(totals1, totals2);
    assert_eq!(trace1.entries, trace2.entries);
    // After healing and settling, all 3 nodes must converge to the exact same total.
    let vals: Vec<u64> = totals1.values().copied().collect();
    assert!(vals.windows(2).all(|w| w[0] == w[1]), "nodes did not converge: {vals:?}");
}

#[test]
fn sim_disk_drops_unfsynced_writes_on_crash() {
    let mut rng = SimRng::new(99);
    let mut disk = SimDisk::new(DiskFaultConfig {
        torn_write_on_crash_prob: 0.0,
        bit_flip_prob: 0.0,
    });
    disk.write_at("wal.log", 0, b"durable").unwrap();
    disk.fsync("wal.log").unwrap();
    disk.append("wal.log", b"_unfsynced").unwrap();
    assert_eq!(disk.read_all("wal.log").unwrap(), b"durable_unfsynced");

    disk.crash(&mut rng);
    assert_eq!(disk.read_all("wal.log").unwrap(), b"durable");
}
