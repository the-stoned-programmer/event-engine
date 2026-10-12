use event_engine::event::{ActionIntent, ClassifiedEvent, RawEvent, TaskStatus, Tier};
use event_engine::queue::PersistentQueue;
use tempfile::NamedTempFile;

#[test]
fn test_enqueue_and_atomic_claim() {
    let queue = PersistentQueue::open_in_memory().unwrap();

    let event1 = ClassifiedEvent {
        id: "task-1".to_string(),
        raw_event: RawEvent::new("http", "Task 1 payload"),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        confidence: 0.95,
        requires_browser: false,
        reasoning: None,
    };

    let event2 = ClassifiedEvent {
        id: "task-2".to_string(),
        raw_event: RawEvent::new("http", "Task 2 payload"),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        confidence: 0.90,
        requires_browser: false,
        reasoning: None,
    };

    let event3 = ClassifiedEvent {
        id: "task-3".to_string(),
        raw_event: RawEvent::new("http", "Task 3 payload"),
        tier: Tier::Tier2Fast,
        intent: ActionIntent::WebScrape,
        confidence: 0.88,
        requires_browser: true,
        reasoning: None,
    };

    queue.enqueue(&event1).unwrap();
    queue.enqueue(&event2).unwrap();
    queue.enqueue(&event3).unwrap();

    // Worker A claims Tier 1
    let claimed_1 = queue.claim_task(Tier::Tier1Local, "worker-a").unwrap();
    assert!(claimed_1.is_some());
    let task_1 = claimed_1.unwrap();
    assert_eq!(task_1.id, "task-1");
    assert_eq!(task_1.status, TaskStatus::Processing);
    assert_eq!(task_1.worker_id, Some("worker-a".to_string()));

    // Worker B claims Tier 1
    let claimed_2 = queue.claim_task(Tier::Tier1Local, "worker-b").unwrap();
    assert!(claimed_2.is_some());
    let task_2 = claimed_2.unwrap();
    assert_eq!(task_2.id, "task-2");

    // Tier 1 has no more pending tasks
    let claimed_none = queue.claim_task(Tier::Tier1Local, "worker-c").unwrap();
    assert!(claimed_none.is_none());

    // Worker C claims Tier 2
    let claimed_3 = queue.claim_task(Tier::Tier2Fast, "worker-c").unwrap();
    assert!(claimed_3.is_some());
    let task_3 = claimed_3.unwrap();
    assert_eq!(task_3.id, "task-3");
    assert!(task_3.requires_browser);
}

#[test]
fn test_complete_task() {
    let queue = PersistentQueue::open_in_memory().unwrap();
    let event = ClassifiedEvent {
        id: "task-comp".to_string(),
        raw_event: RawEvent::new("file", "Summarize text"),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        confidence: 0.92,
        requires_browser: false,
        reasoning: None,
    };
    queue.enqueue(&event).unwrap();

    let claimed = queue
        .claim_task(Tier::Tier1Local, "worker-1")
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, "task-comp");

    queue
        .complete_task("task-comp", "Summary generated", "qwen2.5-coder:latest")
        .unwrap();

    let record = queue.get_task("task-comp").unwrap().unwrap();
    assert_eq!(record.status, TaskStatus::Completed);
    assert_eq!(record.result_output, Some("Summary generated".to_string()));
    assert_eq!(record.model_used, Some("qwen2.5-coder:latest".to_string()));
    assert!(record.completed_at.is_some());
}

#[test]
fn test_retry_and_fail_task() {
    let queue = PersistentQueue::open_in_memory().unwrap();
    let event = ClassifiedEvent {
        id: "task-fail".to_string(),
        raw_event: RawEvent::new("stdin", "Risky task"),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        confidence: 0.85,
        requires_browser: false,
        reasoning: None,
    };
    queue.enqueue(&event).unwrap();

    // Claim 1
    let _ = queue
        .claim_task(Tier::Tier1Local, "worker-1")
        .unwrap()
        .unwrap();
    // Fail 1 -> resets to pending
    let status_1 = queue.fail_task("task-fail", "Timeout 1").unwrap();
    assert_eq!(status_1, TaskStatus::Pending);

    // Claim 2
    let _ = queue
        .claim_task(Tier::Tier1Local, "worker-1")
        .unwrap()
        .unwrap();
    // Fail 2 -> resets to pending
    let status_2 = queue.fail_task("task-fail", "Timeout 2").unwrap();
    assert_eq!(status_2, TaskStatus::Pending);

    // Claim 3
    let _ = queue
        .claim_task(Tier::Tier1Local, "worker-1")
        .unwrap()
        .unwrap();
    // Fail 3 -> reached max retries (3) -> Final Failed status
    let status_3 = queue.fail_task("task-fail", "Fatal error").unwrap();
    assert_eq!(status_3, TaskStatus::Failed);

    let final_record = queue.get_task("task-fail").unwrap().unwrap();
    assert_eq!(final_record.status, TaskStatus::Failed);
    assert_eq!(final_record.retry_count, 3);
}

#[test]
fn test_escalation_workflow() {
    let queue = PersistentQueue::open_in_memory().unwrap();
    let event = ClassifiedEvent {
        id: "task-esc".to_string(),
        raw_event: RawEvent::new("socket", "Complex code refactor"),
        tier: Tier::Tier1Local,
        intent: ActionIntent::Code,
        confidence: 0.60,
        requires_browser: false,
        reasoning: None,
    };
    queue.enqueue(&event).unwrap();

    let _ = queue
        .claim_task(Tier::Tier1Local, "worker-local")
        .unwrap()
        .unwrap();

    // Worker local realizes task is too complex, escalates to Tier 2
    queue
        .escalate_task(
            "task-esc",
            Tier::Tier2Fast,
            "Local model context limit reached",
        )
        .unwrap();

    // Local worker finds nothing in Tier 1
    assert!(queue
        .claim_task(Tier::Tier1Local, "worker-local")
        .unwrap()
        .is_none());

    // Tier 2 worker finds the escalated task!
    let claimed_tier2 = queue
        .claim_task(Tier::Tier2Fast, "worker-frontier")
        .unwrap();
    assert!(claimed_tier2.is_some());
    let task = claimed_tier2.unwrap();
    assert_eq!(task.id, "task-esc");
    assert_eq!(task.tier, Tier::Tier2Fast);
}

#[test]
fn test_crash_recovery_of_stranded_tasks() {
    let queue = PersistentQueue::open_in_memory().unwrap();
    let event = ClassifiedEvent {
        id: "task-crash".to_string(),
        raw_event: RawEvent::new("http", "Crash test"),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        confidence: 0.90,
        requires_browser: false,
        reasoning: None,
    };
    queue.enqueue(&event).unwrap();

    // Task claimed by a worker that dies
    let _ = queue
        .claim_task(Tier::Tier1Local, "dead-worker")
        .unwrap()
        .unwrap();

    // Verify currently processing
    let rec = queue.get_task("task-crash").unwrap().unwrap();
    assert_eq!(rec.status, TaskStatus::Processing);

    // Call crash recovery with 0 seconds timeout to simulate expired lease
    let recovered = queue.recover_stranded_tasks(0).unwrap();
    assert_eq!(recovered, 1);

    // Should now be back to pending
    let rec_after = queue.get_task("task-crash").unwrap().unwrap();
    assert_eq!(rec_after.status, TaskStatus::Pending);
    assert_eq!(rec_after.retry_count, 1);
    assert!(rec_after.claimed_at.is_none());

    // New worker can re-claim it cleanly
    let reclaimed = queue
        .claim_task(Tier::Tier1Local, "healthy-worker")
        .unwrap();
    assert!(reclaimed.is_some());
}

#[test]
fn test_persistent_db_reopen() {
    let temp_file = NamedTempFile::new().unwrap();
    let db_path = temp_file.path().to_path_buf();

    // Open connection 1, insert tasks
    {
        let queue1 = PersistentQueue::open(&db_path).unwrap();
        let event = ClassifiedEvent {
            id: "task-disk".to_string(),
            raw_event: RawEvent::new("http", "Persistent disk task"),
            tier: Tier::Tier3Heavy,
            intent: ActionIntent::Document,
            confidence: 0.99,
            requires_browser: false,
            reasoning: None,
        };
        queue1.enqueue(&event).unwrap();
    } // queue1 closed

    // Reopen connection 2 on same file
    {
        let queue2 = PersistentQueue::open(&db_path).unwrap();
        let task = queue2.claim_task(Tier::Tier3Heavy, "worker-heavy").unwrap();
        assert!(task.is_some());
        assert_eq!(task.unwrap().id, "task-disk");
    }
}

#[test]
fn test_system_outputs_crud() {
    use event_engine::queue::SystemOutputRecord;
    use serde_json::json;

    let queue = PersistentQueue::open_in_memory().unwrap();

    let record = SystemOutputRecord {
        id: "out-123".to_string(),
        workflow_id: "uspto_patents".to_string(),
        event_type: "patent.expired".to_string(),
        title: "US10842100 - Autonomous Drone Navigation".to_string(),
        summary: Some("Patent expired due to fee window; public domain IP.".to_string()),
        status: "completed".to_string(),
        assigned_tier: "tier_1".to_string(),
        payload: json!({"patent_number": "US10842100"}),
        artifacts: json!({"google_patents": "https://patents.google.com/patent/US10842100/en"}),
        rich_content_markdown: Some(
            "## Core Innovation\nAutonomous obstacle avoidance.".to_string(),
        ),
        created_at: "2026-10-10T12:00:00Z".to_string(),
    };

    queue
        .upsert_system_output(&record)
        .expect("Failed to upsert system output");

    let retrieved = queue
        .get_system_output("out-123")
        .unwrap()
        .expect("Record should exist");
    assert_eq!(retrieved.title, "US10842100 - Autonomous Drone Navigation");
    assert_eq!(retrieved.assigned_tier, "tier_1");

    let list = queue
        .list_system_outputs(Some("uspto_patents"), Some("tier_1"), 10)
        .unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].id, "out-123");
}
