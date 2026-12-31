//! P1 验收：衰减只结算一次、读取纯投影、时间回拨、迁移事务（固定时钟/临时 SQLite）。

use std::sync::Arc;

use cos_memory::{MemoryStore, Tier, Topic, now_ms};
use cos_test_support::MockAdapter;
use rusqlite::Connection;

const DAY: i64 = 86_400_000;

fn temp_db(tag: &str) -> String {
    std::env::temp_dir()
        .join(format!("cos-memory-p1-{tag}-{}.db", std::process::id()))
        .to_string_lossy()
        .into_owned()
}

fn store_at(path: &str) -> MemoryStore {
    MemoryStore::open(path, Arc::new(MockAdapter::new("p1-mock", vec![]))).unwrap()
}

fn seed(store: &MemoryStore, canonical: &str, ts: i64) -> String {
    store
        .insert_topic(canonical, "状态", ts, Tier::Episodic, false)
        .unwrap()
}

fn topic_named(store: &MemoryStore, canonical: &str) -> Topic {
    store
        .topics()
        .unwrap()
        .into_iter()
        .find(|topic| topic.canonical_name == canonical)
        .expect("topic should exist")
}

fn cleanup(path: &str) {
    let _ = std::fs::remove_file(path);
}

#[test]
fn settle_once_equals_daily_settlement_and_cleanup() {
    let base = 1_700_000_000_000;

    let once_path = temp_db("settle-once");
    let once = store_at(&once_path);
    seed(&once, "吉他练习", base);
    once.apply_decay(base + 7 * DAY).unwrap();
    let once_weight = topic_named(&once, "吉他练习").weight;
    let once_anchor = topic_named(&once, "吉他练习").weight_updated_at_ms;

    let daily_path = temp_db("settle-daily");
    let daily = store_at(&daily_path);
    seed(&daily, "吉他练习", base);
    for day in 1..=7 {
        daily.apply_decay(base + day * DAY).unwrap();
    }
    let daily_weight = topic_named(&daily, "吉他练习").weight;
    let daily_anchor = topic_named(&daily, "吉他练习").weight_updated_at_ms;

    assert!(
        (once_weight - daily_weight).abs() < 1e-9,
        "一次结算 {once_weight} 与每日结算 {daily_weight} 应一致"
    );
    assert_eq!(once_anchor, daily_anchor);
    cleanup(&once_path);
    cleanup(&daily_path);

    // 90 天清理结果一致（单次结算与每日结算都删掉 topics，事件真相源不动）
    let once_path = temp_db("cleanup-once");
    let once = store_at(&once_path);
    seed(&once, "吉他练习", base);
    once.apply_decay(base + 90 * DAY).unwrap();
    assert!(once.topics().unwrap().is_empty());

    let daily_path = temp_db("cleanup-daily");
    let daily = store_at(&daily_path);
    seed(&daily, "吉他练习", base);
    for day in 1..=90 {
        daily.apply_decay(base + day * DAY).unwrap();
    }
    assert!(daily.topics().unwrap().is_empty());
    cleanup(&once_path);
    cleanup(&daily_path);
}

#[test]
fn settling_same_timestamp_repeatedly_is_idempotent() {
    let path = temp_db("idempotent");
    let store = store_at(&path);
    let base = now_ms();
    seed(&store, "吉他练习", base);
    let ts = base + 30 * DAY;
    store.apply_decay(ts).unwrap();
    let first = topic_named(&store, "吉他练习");
    for _ in 0..100 {
        store.apply_decay(ts).unwrap();
    }
    let later = topic_named(&store, "吉他练习");
    assert!((first.weight - later.weight).abs() < 1e-12);
    assert_eq!(first.weight_updated_at_ms, later.weight_updated_at_ms);
    cleanup(&path);
}

#[test]
fn peek_is_pure_read_and_filters_below_threshold() {
    let path = temp_db("peek-pure");
    let store = store_at(&path);
    let base = now_ms();
    let id = seed(&store, "吉他练习", base);
    let before = store.topic(&id).unwrap().unwrap();
    let ts = base + DAY;
    for _ in 0..100 {
        let outcome = store.peek_at("吉他练习", 5, ts).unwrap();
        assert!(!outcome.none);
        assert_eq!(outcome.hits[0].topic_id, id);
    }
    let after = store.topic(&id).unwrap().unwrap();
    assert_eq!(before, after, "读取不得改变权重/讨论时间/激活次数/锚点");

    let stale = store.peek_at("吉他练习", 5, base + 90 * DAY).unwrap();
    assert!(stale.none, "低于阈值的话题即使尚未清理也不得命中");
    let still_there = store.topic(&id).unwrap().unwrap();
    assert_eq!(still_there, before, "peek 不负责清理");
    cleanup(&path);
}

#[test]
fn clock_rollback_does_not_regress_anchor_or_weight() {
    let path = temp_db("rollback");
    let store = store_at(&path);
    let base = now_ms();
    let id = seed(&store, "吉他练习", base);
    store.apply_decay(base + 30 * DAY).unwrap();
    let settled = store.topic(&id).unwrap().unwrap();
    store.apply_decay(base + 10 * DAY).unwrap();
    let rolled = store.topic(&id).unwrap().unwrap();
    assert_eq!(settled, rolled, "时间回拨不得改变锚点与权重");
    store.apply_decay(base + 31 * DAY).unwrap();
    let resumed = store.topic(&id).unwrap().unwrap();
    let expected = settled.weight * (-0.05f64).exp();
    assert!((resumed.weight - expected).abs() < 1e-12);
    assert_eq!(resumed.weight_updated_at_ms, base + 31 * DAY);
    cleanup(&path);
}

#[test]
fn threshold_boundary_keeps_then_forgets() {
    let path = temp_db("threshold");
    let store = store_at(&path);
    let base = now_ms();
    seed(&store, "吉他练习", base);
    // episodic：exp(-0.05*78) ≈ 0.02024 > 0.02；exp(-0.05*79) ≈ 0.01925 < 0.02
    store.apply_decay(base + 78 * DAY).unwrap();
    let le = topic_named(&store, "吉他练习");
    assert!(le.weight > 0.02);
    store.apply_decay(base + 79 * DAY).unwrap();
    assert!(store.topics().unwrap().is_empty());
    cleanup(&path);
}

#[test]
fn write_paths_settle_effective_weight_before_mutation() {
    let path = temp_db("writes");
    let store = store_at(&path);
    let base = now_ms();
    let id = seed(&store, "吉他练习", base);
    store.apply_decay(base + 30 * DAY).unwrap();
    let decayed = topic_named(&store, "吉他练习").weight;

    store.activate(&id, base + 30 * DAY).unwrap();
    let activated = topic_named(&store, "吉他练习");
    assert!((activated.weight - decayed * 1.1).abs() < 1e-12);
    assert_eq!(activated.last_discussed_at, base + 30 * DAY);
    assert_eq!(activated.weight_updated_at_ms, base + 30 * DAY);
    assert_eq!(activated.activation_count, 1);

    store.weaken(&id, 0.3, None, base + 31 * DAY).unwrap();
    let weakened = topic_named(&store, "吉他练习");
    let expected_demote = activated.weight * (-0.05f64).exp() * 0.3;
    assert!((weakened.weight - expected_demote).abs() < 1e-12);
    assert_eq!(weakened.weight_updated_at_ms, base + 31 * DAY);

    store
        .update_topic_merged(&id, "新状态", None, base + 32 * DAY)
        .unwrap();
    let merged = topic_named(&store, "吉他练习");
    let expected_merge = expected_demote * (-0.05f64).exp();
    assert!((merged.weight - expected_merge).abs() < 1e-12);
    assert_eq!(merged.weight_updated_at_ms, base + 32 * DAY);
    assert_eq!(merged.last_discussed_at, base + 32 * DAY);
    assert_eq!(merged.n_times, 2);
    cleanup(&path);
}

fn create_legacy_db(path: &str, rows: &[(&str, &str, f64, i64)]) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TABLE topics (
           topic_id TEXT PRIMARY KEY,
           canonical_name TEXT NOT NULL,
           aliases TEXT NOT NULL DEFAULT '[]',
           state_summary TEXT NOT NULL,
           embedding BLOB,
           created_at INTEGER NOT NULL,
           last_discussed_at INTEGER NOT NULL,
           n_times INTEGER NOT NULL DEFAULT 1,
           tier TEXT NOT NULL DEFAULT 'episodic',
           weight REAL NOT NULL DEFAULT 1.0,
           activation_count INTEGER NOT NULL DEFAULT 0,
           uncertain INTEGER NOT NULL DEFAULT 0
         );",
    )
    .unwrap();
    for (id, name, weight, last) in rows {
        conn.execute(
            "INSERT INTO topics
               (topic_id, canonical_name, state_summary, created_at, last_discussed_at, tier, weight)
             VALUES (?1, ?2, '旧状态', ?4, ?4, 'episodic', ?3)",
            rusqlite::params![id, name, weight, last],
        )
        .unwrap();
    }
}

#[test]
fn legacy_database_migrates_anchor_once_and_keeps_weight() {
    let path = temp_db("migrate");
    let observed = now_ms();
    let past = observed - 10 * DAY;
    let future = observed + 10 * DAY;
    create_legacy_db(
        &path,
        &[
            ("t-past", "旧话题", 0.5, past),
            ("t-future", "未来话题", 0.25, future),
        ],
    );

    let before_open = now_ms();
    let store = store_at(&path);
    let after_open = now_ms();
    let past_topic = topic_named(&store, "旧话题");
    assert!(
        (past_topic.weight - 0.5).abs() < 1e-9,
        "迁移必须保留现有权重"
    );
    assert!(
        past_topic.weight_updated_at_ms >= before_open
            && past_topic.weight_updated_at_ms <= after_open
    );
    let future_topic = topic_named(&store, "未来话题");
    assert!((future_topic.weight - 0.25).abs() < 1e-9);
    assert_eq!(future_topic.weight_updated_at_ms, future);
    let first_anchor = past_topic.weight_updated_at_ms;
    drop(store);

    let conn = Connection::open(&path).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        version, 3,
        "迁移后 schema 版本应推进到最新（含 pending_digests）"
    );
    drop(conn);

    let store = store_at(&path);
    let past_topic = topic_named(&store, "旧话题");
    assert!(past_topic.weight <= 0.5 && past_topic.weight > 0.4999);
    assert!(past_topic.weight_updated_at_ms >= first_anchor);
    cleanup(&path);
}

#[test]
fn migration_failure_rolls_back_and_can_be_retried() {
    let path = temp_db("migrate-fail");
    let now = now_ms();
    create_legacy_db(&path, &[("t-1", "旧话题", 0.75, now)]);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_anchor BEFORE UPDATE OF weight_updated_at_ms ON topics
         BEGIN SELECT RAISE(ABORT, 'simulated migration failure'); END;",
    )
    .unwrap();
    drop(conn);

    let error = match MemoryStore::open(&path, Arc::new(MockAdapter::new("p1-mock", vec![]))) {
        Ok(_) => panic!("迁移应当失败"),
        Err(error) => error,
    };
    assert!(
        error.to_string().contains("simulated migration failure"),
        "{error}"
    );

    let conn = Connection::open(&path).unwrap();
    let version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(version, 0, "失败的迁移不得推进版本");
    let columns: Vec<String> = {
        let mut statement = conn.prepare("PRAGMA table_info(topics)").unwrap();
        let rows = statement
            .query_map([], |row| row.get::<_, String>(1))
            .unwrap();
        rows.collect::<Result<Vec<_>, _>>().unwrap()
    };
    assert!(
        !columns
            .iter()
            .any(|column| column == "weight_updated_at_ms"),
        "失败的迁移必须回滚 ALTER TABLE: {columns:?}"
    );
    conn.execute_batch("DROP TRIGGER fail_anchor;").unwrap();
    drop(conn);

    let store = store_at(&path);
    let topic = topic_named(&store, "旧话题");
    assert!((topic.weight - 0.75).abs() < 1e-9);
    assert!(topic.weight_updated_at_ms >= now);
    cleanup(&path);
}

#[tokio::test]
async fn legacy_recall_still_activates_while_peek_stays_pure() {
    let path = temp_db("recall-compat");
    let store = store_at(&path);
    let base = now_ms();
    let id = seed(&store, "吉他练习", base);
    let peeked = store.peek_at("吉他练习", 5, base).unwrap();
    assert!(!peeked.none);
    let untouched = store.topic(&id).unwrap().unwrap();
    assert_eq!(untouched.activation_count, 0);
    assert_eq!(untouched.last_discussed_at, base);
    assert_eq!(untouched.weight, 1.0);

    let outcome = store.recall("吉他练习", 5).await.unwrap();
    assert!(!outcome.none);
    let activated = store.topic(&id).unwrap().unwrap();
    assert_eq!(activated.activation_count, 1);
    assert_eq!(activated.weight, 1.0);
    cleanup(&path);
}
