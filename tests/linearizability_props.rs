use tessera::check::history::{HistoryEntry, OpKind, OpOutput};
use tessera::check::linearizability::{check_linearizability, LinearizabilityResult};
use tessera::env::sim::SimRng;
use tessera::env::Rng;

#[test]
fn sequential_history_is_linearizable() {
    let history = vec![
        HistoryEntry {
            op_id: 1,
            key: "x".into(),
            kind: OpKind::Put("a".into()),
            output: OpOutput::Ok,
            invoke_ns: 10,
            return_ns: Some(20),
        },
        HistoryEntry {
            op_id: 2,
            key: "x".into(),
            kind: OpKind::Get,
            output: OpOutput::Value(Some("a".into())),
            invoke_ns: 25,
            return_ns: Some(30),
        },
        HistoryEntry {
            op_id: 3,
            key: "x".into(),
            kind: OpKind::Delete,
            output: OpOutput::Value(Some("a".into())),
            invoke_ns: 35,
            return_ns: Some(40),
        },
        HistoryEntry {
            op_id: 4,
            key: "x".into(),
            kind: OpKind::Get,
            output: OpOutput::Value(None),
            invoke_ns: 45,
            return_ns: Some(50),
        },
    ];
    assert_eq!(check_linearizability(&history), LinearizabilityResult::Linearizable);
}

#[test]
fn stale_read_is_non_linearizable() {
    let history = vec![
        HistoryEntry {
            op_id: 1,
            key: "x".into(),
            kind: OpKind::Put("v1".into()),
            output: OpOutput::Ok,
            invoke_ns: 10,
            return_ns: Some(20),
        },
        HistoryEntry {
            op_id: 2,
            key: "x".into(),
            kind: OpKind::Put("v2".into()),
            output: OpOutput::Ok,
            invoke_ns: 30,
            return_ns: Some(40),
        },
        // Stale read returning v1 after Put(v2) completed!
        HistoryEntry {
            op_id: 3,
            key: "x".into(),
            kind: OpKind::Get,
            output: OpOutput::Value(Some("v1".into())),
            invoke_ns: 50,
            return_ns: Some(60),
        },
    ];
    assert!(!check_linearizability(&history).is_ok());
}

#[test]
fn concurrent_overlapping_ops_can_reorder() {
    // Op 1 Put("v1") [10, 50], Op 2 Put("v2") [15, 45], Op 3 Get -> "v1" [55, 60]
    // Linearizable order: Put(v2) -> Put(v1) -> Get("v1")
    let history = vec![
        HistoryEntry {
            op_id: 1,
            key: "k".into(),
            kind: OpKind::Put("v1".into()),
            output: OpOutput::Ok,
            invoke_ns: 10,
            return_ns: Some(50),
        },
        HistoryEntry {
            op_id: 2,
            key: "k".into(),
            kind: OpKind::Put("v2".into()),
            output: OpOutput::Ok,
            invoke_ns: 15,
            return_ns: Some(45),
        },
        HistoryEntry {
            op_id: 3,
            key: "k".into(),
            kind: OpKind::Get,
            output: OpOutput::Value(Some("v1".into())),
            invoke_ns: 55,
            return_ns: Some(60),
        },
    ];
    assert_eq!(check_linearizability(&history), LinearizabilityResult::Linearizable);
}

#[test]
fn incomplete_unknown_op_may_or_may_not_take_effect() {
    let history = vec![
        HistoryEntry {
            op_id: 1,
            key: "k".into(),
            kind: OpKind::Put("ghost".into()),
            output: OpOutput::Unknown,
            invoke_ns: 10,
            return_ns: None,
        },
        HistoryEntry {
            op_id: 2,
            key: "k".into(),
            kind: OpKind::Get,
            output: OpOutput::Value(Some("ghost".into())),
            invoke_ns: 20,
            return_ns: Some(30),
        },
    ];
    assert_eq!(check_linearizability(&history), LinearizabilityResult::Linearizable);
}

#[test]
fn property_randomized_sequential_histories_with_jitter_are_linearizable() {
    let mut rng = SimRng::new(777);
    for trial in 0..100 {
        let mut model: Option<String> = None;
        let mut history = Vec::new();
        let mut t = 100u64;
        for i in 0..25u64 {
            let lin_point = t + rng.gen_range(5, 20);
            let invoke_ns = lin_point - rng.gen_range(1, 5);
            let return_ns = lin_point + rng.gen_range(1, 5);
            t = lin_point + 1;

            let (kind, output) = match rng.gen_range(0, 3) {
                0 => {
                    let v = format!("v{trial}_{i}");
                    model = Some(v.clone());
                    (OpKind::Put(v), OpOutput::Ok)
                }
                1 => (OpKind::Get, OpOutput::Value(model.clone())),
                _ => {
                    let prev = model.take();
                    (OpKind::Delete, OpOutput::Value(prev))
                }
            };
            history.push(HistoryEntry {
                op_id: i,
                key: "prop".into(),
                kind,
                output,
                invoke_ns,
                return_ns: Some(return_ns),
            });
        }
        assert!(
            check_linearizability(&history).is_ok(),
            "trial {trial} should be linearizable"
        );
    }
}
