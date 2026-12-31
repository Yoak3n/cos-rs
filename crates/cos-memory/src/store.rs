//! 存储层：SQLite 五表 schema + 行类型 + 衰减/激活/复活。

use std::sync::{Arc, Mutex};

use cos_core::Service;
use cos_llm::LlmAdapter;
use rusqlite::{Connection, TransactionBehavior, params};

use crate::error::{MemoryError, Result};

/// 记忆分层（决定"怎么到达 agent"，不是排序维度）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tier {
    /// 共同经历（recall 通道，衰减 0.05/天）。
    Episodic,
    /// 一次性琐事（recall 通道低权重，衰减 0.15/天）。
    Trivia,
}

impl Tier {
    /// 解析存储值。
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "episodic" => Ok(Self::Episodic),
            "trivia" => Ok(Self::Trivia),
            other => Err(MemoryError::Invalid(format!("未知 tier: {other}"))),
        }
    }

    /// 存储值。
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Episodic => "episodic",
            Self::Trivia => "trivia",
        }
    }

    /// 日衰减率（设计文档 §5）。
    pub fn decay_rate(&self) -> f64 {
        match self {
            Self::Episodic => 0.05,
            Self::Trivia => 0.15,
        }
    }

    /// 遗忘阈值（设计文档 §5）。
    pub fn forget_threshold(&self) -> f64 {
        match self {
            Self::Episodic => 0.02,
            Self::Trivia => 0.10,
        }
    }
}

/// 提取的三类事实（设计文档 §7.6）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactKind {
    /// 关于用户 → profile。
    User,
    /// 关于自己 → agent_model。
    SelfFacts,
    /// 关于关系 → relationship。
    Relation,
}

/// 主题类别：普通话题，或用户明确确认的偏好（专用写入路径）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopicKind {
    /// 普通记忆话题。
    Topic,
    /// 已确认偏好（用户明确指定/确认）。
    Preference,
}

impl TopicKind {
    /// 解析存储值。
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "topic" => Ok(Self::Topic),
            "preference" => Ok(Self::Preference),
            other => Err(MemoryError::Invalid(format!("未知 topic kind: {other}"))),
        }
    }

    /// 存储值。
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Topic => "topic",
            Self::Preference => "preference",
        }
    }
}

impl FactKind {
    /// 解析提取器输出。
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "user" => Ok(Self::User),
            "self" => Ok(Self::SelfFacts),
            "relation" => Ok(Self::Relation),
            other => Err(MemoryError::Invalid(format!("未知 fact kind: {other}"))),
        }
    }
}

/// 陈述动作三态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactAction {
    /// 新事实。
    New,
    /// 延伸既有状态。
    Extend,
    /// 纠正：替换旧状态 + 旧陈述 superseded。
    Correct,
}

impl FactAction {
    /// 解析提取器输出。
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "new" => Ok(Self::New),
            "extend" => Ok(Self::Extend),
            "correct" => Ok(Self::Correct),
            other => Err(MemoryError::Invalid(format!("未知 fact action: {other}"))),
        }
    }
}

/// topics 行（recall 只查这层）。
#[derive(Debug, Clone, PartialEq)]
pub struct Topic {
    /// 不透明稳定 id（身份，绝不随改名变化）。
    pub topic_id: String,
    /// 当前规范名（标签，可随合并更新）。
    pub canonical_name: String,
    /// 历史表述集合（别名）。
    pub aliases: Vec<String>,
    /// 合并后的当前状态。
    pub state_summary: String,
    /// 创建时间（epoch 毫秒）。
    pub created_at: i64,
    /// 最近讨论时间（epoch 毫秒）。
    pub last_discussed_at: i64,
    /// 讨论次数。
    pub n_times: i64,
    /// 分层。
    pub tier: Tier,
    /// 主题类别（普通话题 / 已确认偏好）。
    pub kind: TopicKind,
    /// 当前权重（遗忘曲线）。
    pub weight: f64,
    /// 权重锚点时间（epoch 毫秒）：`weight` 在该时刻结算，之后按 tier 速率衰减。
    pub weight_updated_at_ms: i64,
    /// 唤醒次数（recall 命中累积）。
    pub activation_count: i64,
    /// 保守新建标记（LLM 不确定）。
    pub uncertain: bool,
}

impl Topic {
    /// 在 `ts` 时刻的有效权重（只投影，不写库；时间回拨不降低/增加权重）。
    pub fn effective_weight_at(&self, ts: i64) -> f64 {
        decayed_weight(self.weight, self.tier, self.weight_updated_at_ms, ts)
    }
}

/// 关系卡（单行，常驻注入）。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RelationCard {
    /// 关于用户。
    pub profile: String,
    /// 关于自己。
    pub agent_model: String,
    /// 我们之间。
    pub relationship: String,
    /// 最近更新（epoch 毫秒）。
    pub updated_at: i64,
}

impl Service for MemoryStore {
    const NAME: &'static str = "memory";
}

/// 记忆存储（`ctx.provide` 为 `"memory"`）。
pub struct MemoryStore {
    conn: Mutex<Connection>,
    llm: Arc<dyn LlmAdapter>,
    /// 串行化所有写管线（不持有数据库锁等待模型）。
    write_lock: tokio::sync::Mutex<()>,
    /// 串行化需要长时 LLM 抽取的写管线（apply_turn/digest/转录 ingest）。
    /// 长时网络等待只持有本锁而不持有数据库/写锁，前台显式写入不被阻塞。
    pipeline_lock: tokio::sync::Mutex<()>,
}

/// 当前 schema 版本（SQLite `PRAGMA user_version`）。
const SCHEMA_VERSION: i64 = 3;

/// 最新 schema（新库直接建；旧库迁移后补表/索引）。
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS events (
  event_id   INTEGER PRIMARY KEY AUTOINCREMENT,
  topic_id   TEXT NOT NULL,
  statement  TEXT NOT NULL,
  ts         INTEGER NOT NULL,
  superseded INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS topics (
  topic_id           TEXT PRIMARY KEY,
  canonical_name     TEXT NOT NULL,
  aliases            TEXT NOT NULL DEFAULT '[]',
  state_summary      TEXT NOT NULL,
  embedding          BLOB,
  created_at         INTEGER NOT NULL,
  last_discussed_at  INTEGER NOT NULL,
  n_times            INTEGER NOT NULL DEFAULT 1,
  tier               TEXT NOT NULL DEFAULT 'episodic',
  kind               TEXT NOT NULL DEFAULT 'topic',
  weight             REAL NOT NULL DEFAULT 1.0,
  weight_updated_at_ms INTEGER NOT NULL DEFAULT 0,
  activation_count   INTEGER NOT NULL DEFAULT 0,
  uncertain          INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS relation_card (
  id            INTEGER PRIMARY KEY CHECK (id = 1),
  profile       TEXT NOT NULL DEFAULT '',
  agent_model   TEXT NOT NULL DEFAULT '',
  relationship  TEXT NOT NULL DEFAULT '',
  updated_at    INTEGER NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO relation_card (id, profile, agent_model, relationship, updated_at)
  VALUES (1, '', '', '', 0);
CREATE TABLE IF NOT EXISTS promises (
  promise_id  TEXT PRIMARY KEY,
  topic_id    TEXT,
  content     TEXT NOT NULL,
  status      TEXT NOT NULL DEFAULT 'open',
  created_at  INTEGER NOT NULL,
  due_at      INTEGER
);
CREATE TABLE IF NOT EXISTS self_history (
  action_id INTEGER PRIMARY KEY AUTOINCREMENT,
  kind      TEXT NOT NULL,
  topic_id  TEXT,
  content   TEXT NOT NULL,
  ts        INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS session_state (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ingest_events (
  event_id       TEXT PRIMARY KEY,
  source_session TEXT NOT NULL,
  source_turn    INTEGER NOT NULL,
  source         TEXT NOT NULL,
  observed_at_ms INTEGER NOT NULL,
  content        TEXT NOT NULL,
  topic_id       TEXT,
  state          TEXT NOT NULL DEFAULT 'pending',
  attempts       INTEGER NOT NULL DEFAULT 1,
  last_error     TEXT,
  created_at_ms  INTEGER NOT NULL,
  updated_at_ms  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS topic_sources (
  topic_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  PRIMARY KEY (topic_id, event_id)
);
CREATE TABLE IF NOT EXISTS pending_digests (
  request_key    TEXT PRIMARY KEY,
  transcript     TEXT NOT NULL,
  ts             INTEGER NOT NULL,
  attempts       INTEGER NOT NULL DEFAULT 0,
  last_error     TEXT,
  created_at_ms  INTEGER NOT NULL,
  updated_at_ms  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_topic_sources_event ON topic_sources(event_id);
CREATE INDEX IF NOT EXISTS idx_topics_last ON topics(last_discussed_at);
CREATE INDEX IF NOT EXISTS idx_events_topic ON events(topic_id);
";

/// 当前 epoch 毫秒。
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("系统时间早于 Unix epoch")
        .as_millis() as i64
}

/// 从锚点时刻 `anchor_ms` 衰减到 `ts` 的有效权重（`ts < anchor_ms` 时不衰减）。
pub(crate) fn decayed_weight(weight: f64, tier: Tier, anchor_ms: i64, ts: i64) -> f64 {
    let elapsed_days = ts.saturating_sub(anchor_ms).max(0) as f64 / 86_400_000.0;
    weight * (-tier.decay_rate() * elapsed_days).exp()
}

/// 表是否存在（迁移用）。
fn table_exists(conn: &Connection, table: &str) -> Result<bool> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [table],
        |row| row.get(0),
    )?;
    Ok(exists)
}

/// 列是否存在（迁移用）。
fn has_column(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut statement = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

/// 版本化事务迁移：旧库（user_version = 0）补 `weight_updated_at_ms` 并初始化锚点。
///
/// 旧库没有上次结算时间：锚点按迁移时刻与 `last_discussed_at` 的较大值初始化，
/// 保留现有权重（放弃迁移前无法确认的未结算衰减）。迁移在单个事务内完成，失败回滚。
fn migrate(conn: &mut Connection, migrated_at: i64) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let version: i64 = tx.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if version > SCHEMA_VERSION {
        return Err(MemoryError::Invalid(format!(
            "记忆库 schema 版本 {version} 高于当前支持的 {SCHEMA_VERSION}"
        )));
    }
    if version < SCHEMA_VERSION {
        if version < 1 {
            let has_topics = table_exists(&tx, "topics")?;
            if has_topics && !has_column(&tx, "topics", "weight_updated_at_ms")? {
                tx.execute_batch(
                    "ALTER TABLE topics ADD COLUMN weight_updated_at_ms INTEGER NOT NULL DEFAULT 0;",
                )?;
            }
            if has_topics {
                tx.execute(
                    "UPDATE topics SET weight_updated_at_ms = MAX(?1, last_discussed_at)
                     WHERE weight_updated_at_ms = 0",
                    [migrated_at],
                )?;
            }
        }
        if version < 2 {
            let has_topics = table_exists(&tx, "topics")?;
            if has_topics && !has_column(&tx, "topics", "kind")? {
                tx.execute_batch(
                    "ALTER TABLE topics ADD COLUMN kind TEXT NOT NULL DEFAULT 'topic';",
                )?;
            }
        }
        tx.execute_batch(SCHEMA)?;
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    }
    tx.commit()?;
    Ok(())
}

/// 新主题 id（不透明、稳定）。
pub(crate) fn new_topic_id() -> String {
    // 同一毫秒内连续新建多个主题也必须唯一（进程内单调序号）。
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("t-{:016x}-{:06x}", now_ms() as u64, seq & 0xff_ffff)
}

impl MemoryStore {
    /// 打开（或创建）存储；父目录不存在时自动创建。
    pub fn open(path: &str, llm: Arc<dyn LlmAdapter>) -> Result<Self> {
        if let Some(parent) = std::path::Path::new(path).parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path)?;
        let now = now_ms();
        migrate(&mut conn, now)?;
        let store = Self {
            conn: Mutex::new(conn),
            llm,
            write_lock: tokio::sync::Mutex::new(()),
            pipeline_lock: tokio::sync::Mutex::new(()),
        };
        store.apply_decay(now)?;
        Ok(store)
    }

    /// 记忆专用 LLM 接缝。
    pub fn llm(&self) -> &Arc<dyn LlmAdapter> {
        &self.llm
    }

    /// 获取写管线串行锁（不持有数据库连接锁；LLM 调用在锁外/无连接锁下进行）。
    pub(crate) async fn begin_write(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.write_lock.lock().await
    }

    /// 获取长时 LLM 写管线的串行锁（不阻塞前台显式证据写入；内部也不持写锁等模型）。
    pub(crate) async fn begin_pipeline(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.pipeline_lock.lock().await
    }

    /// 某主题的来源事件 ID（前台证据 ingest 的去重/追溯元数据）。
    pub(crate) fn source_ids(&self, topic_id: &str) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut statement = conn
            .prepare("SELECT event_id FROM topic_sources WHERE topic_id = ?1 ORDER BY event_id")?;
        let rows = statement.query_map([topic_id], |row| row.get::<_, String>(0))?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// 在单个数据库事务中执行同步闭包（禁止在闭包内 await 模型）。
    pub(crate) fn with_tx<T>(
        &self,
        body: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let value = body(&tx)?;
        tx.commit()?;
        Ok(value)
    }

    /// 全部主题（按最近讨论倒序）。
    pub fn topics(&self) -> Result<Vec<Topic>> {
        let conn = self.conn.lock().unwrap();
        let mut statement = conn.prepare(
            "SELECT topic_id, canonical_name, aliases, state_summary, created_at,
                    last_discussed_at, n_times, tier, weight, activation_count, uncertain,
                    weight_updated_at_ms, kind
             FROM topics ORDER BY last_discussed_at DESC",
        )?;
        let rows = statement.query_map([], row_to_topic)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// 按 id 取主题。
    pub fn topic(&self, topic_id: &str) -> Result<Option<Topic>> {
        let conn = self.conn.lock().unwrap();
        let mut statement = conn.prepare(
            "SELECT topic_id, canonical_name, aliases, state_summary, created_at,
                    last_discussed_at, n_times, tier, weight, activation_count, uncertain,
                    weight_updated_at_ms, kind
             FROM topics WHERE topic_id = ?1",
        )?;
        let mut rows = statement.query_map([topic_id], row_to_topic)?;
        rows.next().transpose().map_err(Into::into)
    }

    /// 关系卡。
    pub fn card(&self) -> Result<RelationCard> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT profile, agent_model, relationship, updated_at FROM relation_card WHERE id = 1",
            [],
            |row| {
                Ok(RelationCard {
                    profile: row.get(0)?,
                    agent_model: row.get(1)?,
                    relationship: row.get(2)?,
                    updated_at: row.get(3)?,
                })
            },
        )
        .map_err(Into::into)
    }

    /// 覆盖关系卡（apply_card_diff 的落库）。
    pub fn set_card(&self, card: &RelationCard) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE relation_card SET profile = ?1, agent_model = ?2, relationship = ?3, updated_at = ?4 WHERE id = 1",
            params![card.profile, card.agent_model, card.relationship, card.updated_at],
        )?;
        Ok(())
    }

    /// 会话级 KV 状态（滚动摘要、digest 进度等，M3）。
    pub fn get_state(&self, key: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().unwrap();
        let mut statement = conn.prepare("SELECT value FROM session_state WHERE key = ?1")?;
        let mut rows = statement.query_map([key], |row| row.get::<_, String>(0))?;
        rows.next().transpose().map_err(Into::into)
    }

    /// 写会话级 KV 状态（upsert）。
    pub fn set_state(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO session_state (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    /// 会话统计（digest 的地面真值输入）：事件数 / 主题数 / 高频主题 / 时间跨度。
    pub fn conversation_stats(&self) -> Result<String> {
        let topics = self.topics()?;
        let events = self.events(None)?;
        let span_days = match (events.first(), events.last()) {
            (Some(first), Some(last)) => (last.2 - first.2) as f64 / 86_400_000.0,
            _ => 0.0,
        };
        let mut ranked: Vec<&Topic> = topics.iter().collect();
        ranked.sort_by_key(|topic| std::cmp::Reverse(topic.n_times));
        let top: Vec<String> = ranked
            .iter()
            .take(3)
            .map(|topic| format!("{}（{} 次）", topic.canonical_name, topic.n_times))
            .collect();
        Ok(format!(
            "事件总数: {}；主题数: {}；时间跨度: {:.1} 天；高频主题: {}",
            events.len(),
            topics.len(),
            span_days,
            if top.is_empty() {
                "无".to_string()
            } else {
                top.join("、")
            }
        ))
    }

    /// 事件表（append-only 真相源）；`topic_id` 过滤可选。
    /// 返回 `(event_id, statement, ts, superseded)`。
    pub fn events(&self, topic_id: Option<&str>) -> Result<Vec<(i64, String, i64, bool)>> {
        let conn = self.conn.lock().unwrap();
        let sql = match topic_id {
            Some(_) => {
                "SELECT event_id, statement, ts, superseded FROM events WHERE topic_id = ?1 ORDER BY event_id"
            }
            None => "SELECT event_id, statement, ts, superseded FROM events ORDER BY event_id",
        };
        let mut statement = conn.prepare(sql)?;
        let map =
            |row: &rusqlite::Row<'_>| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?));
        let rows = match topic_id {
            Some(id) => statement
                .query_map([id], map)?
                .collect::<std::result::Result<Vec<_>, _>>(),
            None => statement
                .query_map([], map)?
                .collect::<std::result::Result<Vec<_>, _>>(),
        };
        rows.map_err(Into::into)
    }

    /// 应用遗忘曲线：从各主题锚点结算到 `ts`，锚点推进到 `ts`（时间回拨不回退）；
    /// 低于阈值 → 删除主题行（events 保留，真相源不改）。结算与推进锚点在同一事务内完成。
    pub fn apply_decay(&self, ts: i64) -> Result<()> {
        self.with_tx(|tx| decay_topics_tx(tx, ts))
    }

    /// 词法阻塞 Stage 1：canonical 或别名精确命中（规范化比较）。
    pub fn topic_by_alias(&self, text: &str) -> Result<Option<Topic>> {
        let needle = normalize(text);
        for topic in self.topics()? {
            let mut names = vec![topic.canonical_name.clone()];
            names.extend(topic.aliases.clone());
            if names.iter().any(|name| normalize(name) == needle) {
                return Ok(Some(topic));
            }
        }
        Ok(None)
    }

    /// 词法候选：字符 bigram Jaccard 相似度 top-k（无 LLM，召回优先）。
    pub fn lexical_candidates(&self, text: &str, k: usize) -> Vec<(Topic, f64)> {
        let mut scored: Vec<(Topic, f64)> = self
            .topics()
            .unwrap_or_default()
            .into_iter()
            .map(|topic| {
                let mut best = bigram_similarity(text, &topic.canonical_name);
                for alias in &topic.aliases {
                    best = best.max(bigram_similarity(text, alias));
                }
                (topic, best)
            })
            .filter(|(_, score)| *score > 0.15)
            .collect();
        scored.sort_by(|a, b| b.1.total_cmp(&a.1));
        scored.truncate(k);
        scored
    }

    /// 主题最近讨论时间（显式激活：先按有效权重结算，再刷新讨论时间/次数/权重）。
    pub fn activate(&self, topic_id: &str, ts: i64) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = {
            let mut statement = tx.prepare(
                "SELECT tier, weight, weight_updated_at_ms, last_discussed_at
                 FROM topics WHERE topic_id = ?1",
            )?;
            let mut rows = statement.query([topic_id])?;
            if let Some(row) = rows.next()? {
                let tier = Tier::parse(&row.get::<_, String>(0)?)?;
                Some((
                    tier,
                    row.get::<_, f64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            } else {
                None
            }
        };
        if let Some((tier, weight, anchor, last)) = row {
            let effective = decayed_weight(weight, tier, anchor, ts);
            let new_weight = (effective * 1.1).min(1.0);
            tx.execute(
                "UPDATE topics SET activation_count = activation_count + 1,
                                   last_discussed_at = ?1,
                                   weight = ?2,
                                   weight_updated_at_ms = ?3
                 WHERE topic_id = ?4",
                params![last.max(ts), new_weight, anchor.max(ts), topic_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// demote：权重压低（可逆的减弱，删除交给遗忘曲线）。
    pub fn weaken(&self, topic_id: &str, factor: f64, reason: Option<&str>, ts: i64) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = {
            let mut statement = tx.prepare(
                "SELECT tier, weight, weight_updated_at_ms FROM topics WHERE topic_id = ?1",
            )?;
            let mut rows = statement.query([topic_id])?;
            if let Some(row) = rows.next()? {
                let tier = Tier::parse(&row.get::<_, String>(0)?)?;
                Some((tier, row.get::<_, f64>(1)?, row.get::<_, i64>(2)?))
            } else {
                None
            }
        };
        if let Some((tier, weight, anchor)) = row {
            let effective = decayed_weight(weight, tier, anchor, ts);
            tx.execute(
                "UPDATE topics SET weight = ?1, weight_updated_at_ms = ?2 WHERE topic_id = ?3",
                params![effective * factor, anchor.max(ts), topic_id],
            )?;
        }
        tx.execute(
            "INSERT INTO self_history (kind, topic_id, content, ts) VALUES ('demote', ?1, ?2, ?3)",
            params![topic_id, reason.unwrap_or("agent 主动淡忘"), ts],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// 落一条事件（append-only 真相源）。
    pub fn append_event(&self, topic_id: &str, statement: &str, ts: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO events (topic_id, statement, ts) VALUES (?1, ?2, ?3)",
            params![topic_id, statement, ts],
        )?;
        Ok(())
    }

    /// correct：旧陈述标记 superseded。
    pub fn supersede_events(&self, topic_id: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE events SET superseded = 1 WHERE topic_id = ?1 AND superseded = 0",
            [topic_id],
        )?;
        Ok(())
    }

    /// 新建主题行（Create）。
    pub fn insert_topic(
        &self,
        canonical_name: &str,
        state_summary: &str,
        ts: i64,
        tier: Tier,
        uncertain: bool,
    ) -> Result<String> {
        let topic_id = new_topic_id();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO topics
               (topic_id, canonical_name, aliases, state_summary, created_at,
                last_discussed_at, n_times, tier, weight, weight_updated_at_ms,
                activation_count, uncertain)
             VALUES (?1, ?2, '[]', ?3, ?4, ?4, 1, ?5, 1.0, ?4, 0, ?6)",
            params![
                topic_id,
                canonical_name,
                state_summary,
                ts,
                tier.as_str(),
                uncertain as i64
            ],
        )?;
        Ok(topic_id)
    }

    /// 合并更新主题行（Merge）：先结算有效权重，再更新状态/讨论时间/次数/别名（同一事务）。
    pub fn update_topic_merged(
        &self,
        topic_id: &str,
        state_summary: &str,
        alias: Option<&str>,
        ts: i64,
    ) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = {
            let mut statement = tx.prepare(
                "SELECT tier, weight, weight_updated_at_ms, last_discussed_at
                 FROM topics WHERE topic_id = ?1",
            )?;
            let mut rows = statement.query([topic_id])?;
            if let Some(row) = rows.next()? {
                let tier = Tier::parse(&row.get::<_, String>(0)?)?;
                Some((
                    tier,
                    row.get::<_, f64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            } else {
                None
            }
        };
        let Some((tier, weight, anchor, last)) = row else {
            tx.commit()?;
            return Ok(());
        };
        let effective = decayed_weight(weight, tier, anchor, ts);
        tx.execute(
            "UPDATE topics SET state_summary = ?1, last_discussed_at = ?2, n_times = n_times + 1,
                               weight = ?3, weight_updated_at_ms = ?4
             WHERE topic_id = ?5",
            params![
                state_summary,
                last.max(ts),
                effective,
                anchor.max(ts),
                topic_id
            ],
        )?;
        if let Some(alias) = alias {
            let aliases_json: String = tx.query_row(
                "SELECT aliases FROM topics WHERE topic_id = ?1",
                [topic_id],
                |row| row.get(0),
            )?;
            let mut aliases: Vec<String> = serde_json::from_str(&aliases_json).unwrap_or_default();
            if !aliases.iter().any(|existing| existing == alias) {
                let canonical: String = tx.query_row(
                    "SELECT canonical_name FROM topics WHERE topic_id = ?1",
                    [topic_id],
                    |row| row.get(0),
                )?;
                if alias != canonical {
                    aliases.push(alias.to_string());
                    tx.execute(
                        "UPDATE topics SET aliases = ?1 WHERE topic_id = ?2",
                        params![serde_json::to_string(&aliases)?, topic_id],
                    )?;
                }
            }
        }
        tx.commit()?;
        Ok(())
    }
}

/// 在事务内结算所有主题衰减（apply_decay 与写管线提交共用）。
pub(crate) fn decay_topics_tx(tx: &rusqlite::Transaction<'_>, ts: i64) -> Result<()> {
    let topics = {
        let mut statement =
            tx.prepare("SELECT topic_id, tier, weight, weight_updated_at_ms FROM topics")?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, f64>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()?
    };
    for (topic_id, tier, weight, anchor) in topics {
        let tier = Tier::parse(&tier)?;
        let decayed = decayed_weight(weight, tier, anchor, ts);
        if decayed < tier.forget_threshold() {
            tx.execute("DELETE FROM topics WHERE topic_id = ?1", [&topic_id])?;
        } else {
            tx.execute(
                "UPDATE topics SET weight = ?1, weight_updated_at_ms = ?2 WHERE topic_id = ?3",
                params![decayed, anchor.max(ts), topic_id],
            )?;
        }
    }
    Ok(())
}

/// 行 → Topic。
fn row_to_topic(row: &rusqlite::Row<'_>) -> rusqlite::Result<Topic> {
    let aliases_json: String = row.get(2)?;
    Ok(Topic {
        topic_id: row.get(0)?,
        canonical_name: row.get(1)?,
        aliases: serde_json::from_str(&aliases_json).unwrap_or_default(),
        state_summary: row.get(3)?,
        created_at: row.get(4)?,
        last_discussed_at: row.get(5)?,
        n_times: row.get(6)?,
        tier: Tier::parse(&row.get::<_, String>(7)?).map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                7,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })?,
        weight: row.get(8)?,
        weight_updated_at_ms: row.get(11)?,
        activation_count: row.get(9)?,
        uncertain: row.get::<_, i64>(10)? != 0,
        kind: {
            let value = row.get::<_, String>(12)?;
            TopicKind::parse(&value).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    12,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?
        },
    })
}

/// 规范化：小写 + 去空白（词法阻塞用）。
pub(crate) fn normalize(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_whitespace())
        .flat_map(char::to_lowercase)
        .collect()
}

/// 字符 bigram Jaccard 相似度（无 embedding 时的词法层）。
pub(crate) fn bigram_similarity(a: &str, b: &str) -> f64 {
    fn bigrams(text: &str) -> std::collections::HashSet<[char; 2]> {
        let chars: Vec<char> = text.chars().collect();
        chars.windows(2).map(|w| [w[0], w[1]]).collect()
    }
    let left = bigrams(&normalize(a));
    let right = bigrams(&normalize(b));
    if left.is_empty() || right.is_empty() {
        return if normalize(a) == normalize(b) {
            1.0
        } else {
            0.0
        };
    }
    let intersection = left.intersection(&right).count() as f64;
    let union = left.union(&right).count() as f64;
    intersection / union
}
