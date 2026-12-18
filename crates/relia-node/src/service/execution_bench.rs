//! Recorded execution scripts through a disposable single-voter node. No public injection API.

use super::*;
use relia_core::FixedClock;
use serde_json::json;

mod driver;
mod market;
mod scenarios;
use scenarios::Case;

const TS: u64 = 1_000_000_000;
const TENANT: TenantId = TenantId::new(1);

struct Step {
    cmd: Command,
    outcome: bool,
}

struct Input {
    envelope: CommandEnvelope,
    outcome: bool,
}

async fn open(dir: &Path) -> Arc<NodeService> {
    let seed = DemoSeed {
        email: "fixture@relia.local".into(),
        password: "fixture".into(),
        tenant_id: TENANT.get(),
    };
    NodeService::open(NodeConfig::new(dir), seed, Arc::new(FixedClock::new(TS)))
        .await
        .unwrap()
}

// Keep setup writes durable but outside the timed input schedule.
async fn fund(service: &NodeService, case: Case, count: usize) -> Vec<AccountId> {
    let mut accounts = Vec::with_capacity(count);
    for start in (0..count).step_by(WRITER_MAX_BATCH_COMMANDS) {
        let end = (start + WRITER_MAX_BATCH_COMMANDS).min(count);
        let open = (start..end)
            .map(|i| {
                let cmd = Command::OpenAccount {
                    currency: "USD".into(),
                    leverage: case.leverage(),
                    group_id: GroupId::new(1),
                };
                (
                    service.next_command(TENANT, None, &format!("open-{i}"), cmd, TS),
                    TS,
                )
            })
            .collect();
        let mut deposits = Vec::new();
        for (reply, _) in service.submit_commands(open).await.unwrap() {
            assert!(reply.is_ok(), "{reply:?}");
            let id = reply.account_id.unwrap();
            accounts.push(id);
            let cmd = Command::Deposit {
                amount: case.funding(),
                currency: "USD".into(),
                reference: "fixture".into(),
            };
            deposits.push((
                service.next_command(TENANT, Some(id), &format!("fund-{}", id.get()), cmd, TS),
                TS,
            ));
        }
        for (reply, _) in service.submit_commands(deposits).await.unwrap() {
            assert!(reply.is_ok(), "{reply:?}");
        }
    }
    accounts
}

fn inputs(service: &NodeService, case: Case, accounts: &[AccountId]) -> Vec<Input> {
    let mut seq = service
        .state_machine
        .with_state(|s| s.quotes[&SymbolId::new(1001)].quote_seq)
        .unwrap();
    let mut inputs = Vec::new();
    for (i, &id) in accounts.iter().enumerate() {
        let steps = case.steps(id, i, &mut seq, TS);
        assert_eq!(steps.iter().filter(|step| step.outcome).count(), 1);
        for (j, step) in steps.into_iter().enumerate() {
            let quote = matches!(step.cmd, Command::RecordQuote { .. });
            let key = if quote {
                String::new()
            } else {
                format!("cycle-{i}-{j}")
            };
            let envelope = service.next_command(TENANT, (!quote).then_some(id), &key, step.cmd, TS);
            inputs.push(Input {
                envelope,
                outcome: step.outcome,
            });
        }
    }
    inputs
}

fn verify(service: &NodeService, case: Case, accounts: &[AccountId]) {
    service
        .state_machine
        .with_state(|s| case.verify_final(s, accounts))
        .unwrap();
    let expected_calls = if matches!(case, Case::MarginCall) {
        accounts.len() as u64
    } else {
        0
    };
    assert_eq!(
        service.metrics.margin_calls.load(Ordering::Relaxed),
        expected_calls
    );
    assert_eq!(service.metrics.stopouts.load(Ordering::Relaxed), 0);
    assert_eq!(service.metrics.ticks_rejected.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn six_execution_paths_survive_durable_apply_and_restart() {
    for case in Case::ALL {
        let dir = tempfile::tempdir().unwrap();
        let service = open(dir.path()).await;
        let accounts = fund(&service, case, 1).await;
        for (i, input) in inputs(&service, case, &accounts).into_iter().enumerate() {
            let (reply, _) = service.submit_command(&input.envelope, TS).await.unwrap();
            assert!(reply.is_ok(), "{} step {i}: {reply:?}", case.name());
            service
                .state_machine
                .with_state(|s| case.verify_step(s, accounts[0], i))
                .unwrap();
        }
        verify(&service, case, &accounts);
        let expected = relia_testkit::state_hash(&service.state_snapshot());
        service.shutdown().await;
        drop(service);
        let restored = open(dir.path()).await;
        assert_eq!(
            relia_testkit::state_hash(&restored.state_snapshot()),
            expected,
            "{} restart",
            case.name()
        );
        println!("restored_state {} {expected}", case.name());
        restored.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "paced release benchmark on disposable disk; see bench/HARDWARE.md"]
async fn durable_execution_1000_inputs_per_second() {
    let dir = tempfile::tempdir().unwrap();
    let fs = std::process::Command::new("stat")
        .args(["-f", "-c", "%T"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(fs.status.success());
    let fs_type = std::str::from_utf8(&fs.stdout).unwrap().trim();
    assert!(
        !matches!(fs_type, "tmpfs" | "ramfs" | "rootfs"),
        "use a disk-backed TMPDIR"
    );
    let cycles = 2_000;
    let mut reports = Vec::new();
    for case in Case::ALL {
        let case_dir = tempfile::tempdir_in(dir.path()).unwrap();
        let service = open(case_dir.path()).await;
        let accounts = fund(&service, case, cycles).await;
        let inputs = inputs(&service, case, &accounts);
        let applied_before = service.state_machine.applied().unwrap().0.unwrap().index;
        let (stop, mut done) = oneshot::channel();
        let maintenance = service.clone();
        let worker = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = &mut done => break,
                    _ = interval.tick() => {
                        maintenance.sync_committed_audit().await.unwrap();
                        maintenance.maybe_snapshot().await.unwrap();
                    }
                }
            }
        });
        let timing = driver::run(&service, inputs.into_iter(), 1_000).await;
        stop.send(()).unwrap();
        worker.await.unwrap();
        assert_eq!(timing["complete"], true, "{}: {timing}", case.name());
        verify(&service, case, &accounts);
        let outcomes_per_second =
            cycles as f64 * 1_000_000.0 / timing["completion_span_micros"].as_u64().unwrap() as f64;
        reports.push(
            json!({"case":case.name(), "verified_cycles":cycles, "timing":timing,
            "verified_outcomes_per_second":outcomes_per_second,
            "raft_entries":service.state_machine.applied().unwrap().0.unwrap().index-applied_before,
            "deals":service.state_machine.with_state(|s| s.deals.len()).unwrap(),
            "margin_calls":service.metrics.margin_calls.load(Ordering::Relaxed)}),
        );
        service.shutdown().await;
    }
    println!(
        "execution_report={}",
        json!({"voters":1,"target_inputs_per_second":1000,"filesystem":fs_type,
            "debug_assertions": cfg!(debug_assertions), "runs":reports})
    );
}
