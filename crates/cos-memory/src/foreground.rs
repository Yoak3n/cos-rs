//! 前台记忆通道（P2）：事件去重/pending、显式偏好写入、精简快照、按稳定 ID 显式删除。
//!
//! 纪律：LLM 提取与落库分离（不持数据库锁等待模型）；最终记忆变更与事件已处理标记同事务；
//! 模型推断/后台派生不能作为新证据；默认不保存原始音视频、屏幕内容或凭据。

use std::collections::HashSet;

use rusqlite::{OptionalExtension, params};

use crate::error::{MemoryError, Result};
use crate::extract;
use crate::pipeline::TurnPair;
use crate::store::{
    FactAction, MemoryStore, RelationCard, Tier, Topic, TopicKind, bigram_similarity,
    decayed_weight, new_topic_id, normalize, now_ms,
};

/// 证据来源：只有用户明确指定与可靠转录可以作为新证据写入。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceSource {
    /// 用户明确指定/在 UI 确认要记住的内容（专用事实写入路径，不走提取器）。
    UserExplicit,
    /// 可靠的用户转录（可经提取器抽取事实）。
    ReliableTranscript,
    /// 模型推断（不能作为新证据）。
    ModelInference,
    /// 后台任务派生（由后台消化；前台只记关联，不能重复写入）。
    BackgroundDerived,
}

impl EvidenceSource {
    /// 存储值。
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::UserExplicit => "user_explicit",
            Self::ReliableTranscript => "reliable_transcript",
            Self::ModelInference => "model_inference",
            Self::BackgroundDerived => "background_derived",
        }
    }
}

/// 一条前台证据输入（不序列化信封，直接 Rust 类型）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Evidence {
    /// 稳定事件 id（持久去重键）。
    pub event_id: String,
    /// 来源会话 id。
    pub source_session: String,
    /// 来源 turn（前台语音无 Agent turn 时可用独立计数，0 表示未知）。
    pub source_turn: u32,
    /// 证据来源类别。
    pub source: EvidenceSource,
    /// 观察时间（epoch 毫秒）。
    pub observed_at_ms: i64,
    /// 证据文本（用户原话/可靠转录等）。
    pub content: String,
    /// 可选主题 id（明确偏好可用于覆盖/定位既有主题）。
    pub topic_id: Option<String>,
}

/// 证据入库结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestOutcome {
    /// 首次处理并提交。
    Applied,
    /// 事件 id 已处理（重复输入不重复强化/提取）。
    Duplicate,
}

/// 快照条目类别。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotKind {
    /// 关系卡必要字段（关于用户）。
    Card,
    /// 已确认偏好。
    Preference,
    /// 相关话题短摘要。
    Topic,
}

/// 前台精简记忆条目。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotEntry {
    /// 主题 id（关系卡条目为 None）。
    pub topic_id: Option<String>,
    /// 条目类别。
    pub kind: SnapshotKind,
    /// 条目文本（完整条目，不做条内截断）。
    pub text: String,
    /// 来源事件 id（关系卡/无来源时为空）。
    pub source_ids: Vec<String>,
}

/// 显式删除的实际清理范围。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ForgetOutcome {
    /// 目标主题 id。
    pub topic_id: String,
    /// 是否删除了主题行。
    pub removed_topic: bool,
    /// 删除的事件数。
    pub removed_events: usize,
    /// 删除的来源关联数。
    pub removed_sources: usize,
    /// 删除的承诺数。
    pub removed_promises: usize,
    /// 删除的自史审计行数。
    pub removed_self_history: usize,
    /// 清空的摘要缓存数。
    pub cleared_summaries: usize,
    /// 被抹除内容的已处理事件数（保留 event_id 作为防重放墓碑）。
    pub scrubbed_ingest_events: usize,
    /// 被清理的关系卡字段名（profile/agent_model/relationship）。
    pub cleared_card_sections: Vec<String>,
}

enum Claim {
    Pending,
    Duplicate,
}

enum PlannedResolution {
    Merge(String),
    Create { uncertain: bool },
}

struct PlannedCard {
    card: RelationCard,
}

enum PlannedTopicOp {
    Create {
        topic_id: String,
        canonical_name: String,
        state_summary: String,
        kind: TopicKind,
        uncertain: bool,
        statement: String,
    },
    Merge {
        topic_id: String,
        state_summary: String,
        canonical_name: Option<String>,
        alias: Option<String>,
        correct: bool,
        statement: String,
        kind: Option<TopicKind>,
        clear_aliases: bool,
    },
}

struct IngestPlan {
    card: Option<PlannedCard>,
    ops: Vec<PlannedTopicOp>,
}

impl MemoryStore {
    /// 前台证据入库：持久去重、pending 状态、LLM 提取与落库分离、最终变更与已处理标记同事务。
    ///
    /// 可靠转录需要 LLM，规划阶段只持有 pipeline 串行锁、不持有写锁，因此网络重试不会
    /// 阻塞用户显式偏好等短路径写入；提交前在写锁内校验快照，冲突时重新规划。
    pub async fn ingest_evidence(&self, evidence: Evidence) -> Result<IngestOutcome> {
        validate_evidence(&evidence)?;
        if !matches!(
            evidence.source,
            EvidenceSource::UserExplicit | EvidenceSource::ReliableTranscript
        ) {
            return Err(MemoryError::Invalid(format!(
                "来源 {:?} 不能作为新证据写入（需用户明确确认或可靠转录）",
                evidence.source
            )));
        }

        if evidence.source == EvidenceSource::UserExplicit {
            // 显式偏好不需要 LLM：短路径在写锁内一次完成，不被后台抽取/重试阻塞。
            let _write = self.begin_write().await;
            match self.claim_event(&evidence)? {
                Claim::Duplicate => return Ok(IngestOutcome::Duplicate),
                Claim::Pending => {}
            }
            let topics = self.topics()?;
            let plan = self.plan_explicit(&evidence, &topics);
            return match self.apply_plan(&evidence, plan) {
                Ok(()) => Ok(IngestOutcome::Applied),
                Err(error) => {
                    let _ = self.record_ingest_error(&evidence.event_id, &error.to_string());
                    Err(error)
                }
            };
        }

        // 可靠转录：先短锁认领 pending，再在无写锁状态下做 LLM 规划。
        {
            let _write = self.begin_write().await;
            match self.claim_event(&evidence)? {
                Claim::Duplicate => return Ok(IngestOutcome::Duplicate),
                Claim::Pending => {}
            }
        }
        let _pipeline = self.begin_pipeline().await;
        for _ in 0..3 {
            let card = self.card()?;
            let topics = self.topics()?;
            let plan = match self.plan_transcript(&evidence, &card, &topics).await {
                Ok(plan) => plan,
                Err(error) => {
                    let _ = self.record_ingest_error(&evidence.event_id, &error.to_string());
                    return Err(error);
                }
            };
            let _write = self.begin_write().await;
            let state: Option<String> = self.with_tx(|tx| {
                Ok(tx
                    .query_row(
                        "SELECT state FROM ingest_events WHERE event_id = ?1",
                        [&evidence.event_id],
                        |row| row.get(0),
                    )
                    .optional()?)
            })?;
            match state.as_deref() {
                Some("processed") => return Ok(IngestOutcome::Duplicate),
                Some("pending") => {}
                other => {
                    return Err(MemoryError::Invalid(format!(
                        "事件 {} 不在 pending 状态: {other:?}",
                        evidence.event_id
                    )));
                }
            }
            if self.card()? != card || self.topics()? != topics {
                drop(_write);
                continue;
            }
            return match self.apply_plan(&evidence, plan) {
                Ok(()) => Ok(IngestOutcome::Applied),
                Err(error) => {
                    drop(_write);
                    let _ = self.record_ingest_error(&evidence.event_id, &error.to_string());
                    Err(error)
                }
            };
        }
        let message = "记忆库并发更新频繁，转录证据未能安全提交";
        let _ = self.record_ingest_error(&evidence.event_id, message);
        Err(MemoryError::Invalid(message.into()))
    }

    /// 前台精简快照（纯读）：关系卡必要字段 → 已确认偏好 → 相关话题短摘要；
    /// 每条带完整 text，按 `max_chars`（Unicode 字符数）整条裁剪，不保留半条。
    pub fn snapshot(
        &self,
        query: &str,
        limit: usize,
        max_chars: usize,
    ) -> Result<Vec<SnapshotEntry>> {
        if max_chars == 0 || limit == 0 {
            return Ok(Vec::new());
        }
        let ts = now_ms();
        let card = self.card()?;
        let topics = self.topics()?;
        let mut candidates: Vec<SnapshotEntry> = Vec::new();

        if !card.profile.trim().is_empty() {
            candidates.push(SnapshotEntry {
                topic_id: None,
                kind: SnapshotKind::Card,
                text: card.profile.trim().to_string(),
                source_ids: Vec::new(),
            });
        }

        let mut preferences: Vec<&Topic> = topics
            .iter()
            .filter(|topic| {
                topic.kind == TopicKind::Preference
                    && topic.effective_weight_at(ts) >= topic.tier.forget_threshold()
            })
            .collect();
        preferences.sort_by(|a, b| {
            b.effective_weight_at(ts)
                .total_cmp(&a.effective_weight_at(ts))
                .then_with(|| b.last_discussed_at.cmp(&a.last_discussed_at))
        });
        for topic in preferences.into_iter().take(limit) {
            candidates.push(self.snapshot_entry(topic, SnapshotKind::Preference)?);
        }

        if !query.trim().is_empty() {
            let related = self.peek_filtered(query, limit, ts, Some(TopicKind::Topic))?;
            for hit in related.hits {
                if let Some(topic) = topics.iter().find(|topic| topic.topic_id == hit.topic_id) {
                    candidates.push(self.snapshot_entry(topic, SnapshotKind::Topic)?);
                }
            }
        }

        let mut used = 0usize;
        let mut entries = Vec::new();
        for entry in candidates {
            let chars = entry.text.chars().count();
            if used + chars <= max_chars {
                used += chars;
                entries.push(entry);
            }
        }
        Ok(entries)
    }

    /// 按稳定 topic_id 显式删除（仅本地单用户范围）；清理关联事件/来源/摘要缓存/卡派生文本。
    /// 保留已处理 event_id 墓碑，防止旧事件重放再次提取。
    pub async fn forget(&self, topic_id: &str) -> Result<ForgetOutcome> {
        if topic_id.trim().is_empty() {
            return Err(MemoryError::Invalid("topic_id 不能为空".into()));
        }
        let _write = self.begin_write().await;
        self.forget_sync(topic_id)
    }

    fn forget_sync(&self, topic_id: &str) -> Result<ForgetOutcome> {
        self.with_tx(|tx| {
            let topic = tx
                .query_row(
                    "SELECT canonical_name, aliases, state_summary FROM topics WHERE topic_id = ?1",
                    [topic_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    },
                )
                .optional()?;
            let Some((canonical, aliases_json, state_summary)) = topic else {
                return Ok(ForgetOutcome {
                    topic_id: topic_id.to_string(),
                    ..ForgetOutcome::default()
                });
            };
            let aliases: Vec<String> = serde_json::from_str(&aliases_json).unwrap_or_default();
            let statements: Vec<String> = {
                let mut statement = tx.prepare("SELECT statement FROM events WHERE topic_id = ?1")?;
                let rows = statement.query_map([topic_id], |row| row.get::<_, String>(0))?;
                rows.collect::<std::result::Result<Vec<_>, _>>()?
            };
            let event_ids: Vec<String> = {
                let mut statement =
                    tx.prepare("SELECT event_id FROM topic_sources WHERE topic_id = ?1")?;
                let rows = statement.query_map([topic_id], |row| row.get::<_, String>(0))?;
                rows.collect::<std::result::Result<Vec<_>, _>>()?
            };

            let mut patterns: Vec<String> = Vec::new();
            patterns.push(canonical);
            patterns.push(state_summary);
            patterns.extend(aliases);
            patterns.extend(statements);
            patterns.retain(|pattern| pattern.chars().count() >= 2);

            let (profile, agent_model, relationship): (String, String, String) = tx.query_row(
                "SELECT profile, agent_model, relationship FROM relation_card WHERE id = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?;
            let scrub = |text: &str| scrub_patterns(text, &patterns);
            let new_profile = scrub(&profile);
            let new_agent_model = scrub(&agent_model);
            let new_relationship = scrub(&relationship);
            let mut cleared_card_sections = Vec::new();
            if new_profile != profile {
                cleared_card_sections.push("profile".to_string());
            }
            if new_agent_model != agent_model {
                cleared_card_sections.push("agent_model".to_string());
            }
            if new_relationship != relationship {
                cleared_card_sections.push("relationship".to_string());
            }
            if !cleared_card_sections.is_empty() {
                tx.execute(
                    "UPDATE relation_card SET profile = ?1, agent_model = ?2, relationship = ?3, updated_at = ?4 WHERE id = 1",
                    params![new_profile, new_agent_model, new_relationship, now_ms()],
                )?;
            }

            let removed_events = tx.execute("DELETE FROM events WHERE topic_id = ?1", [topic_id])?;
            let removed_promises =
                tx.execute("DELETE FROM promises WHERE topic_id = ?1", [topic_id])?;
            let removed_self_history =
                tx.execute("DELETE FROM self_history WHERE topic_id = ?1", [topic_id])?;
            let removed_sources =
                tx.execute("DELETE FROM topic_sources WHERE topic_id = ?1", [topic_id])?;
            let removed_topic = tx.execute("DELETE FROM topics WHERE topic_id = ?1", [topic_id])?;
            let cleared_summaries =
                tx.execute("DELETE FROM session_state WHERE key LIKE 'summary:%'", [])?;
            // 待处理摘要的转录里也可能含被删除的内容，显式删除时一并取消，避免
            // 下次启动补偿把已删除事实重新写回关系卡。
            tx.execute("DELETE FROM pending_digests", [])?;

            let mut scrubbed_ingest_events = 0usize;
            for event_id in event_ids {
                let remaining: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM topic_sources WHERE event_id = ?1",
                    [&event_id],
                    |row| row.get(0),
                )?;
                if remaining == 0 {
                    scrubbed_ingest_events += tx.execute(
                        "UPDATE ingest_events SET content = '', topic_id = NULL WHERE event_id = ?1 AND state = 'processed'",
                        [&event_id],
                    )?;
                }
            }

            Ok(ForgetOutcome {
                topic_id: topic_id.to_string(),
                removed_topic: removed_topic > 0,
                removed_events,
                removed_sources,
                removed_promises,
                removed_self_history,
                cleared_summaries,
                scrubbed_ingest_events,
                cleared_card_sections,
            })
        })
    }

    fn snapshot_entry(&self, topic: &Topic, kind: SnapshotKind) -> Result<SnapshotEntry> {
        let text = if topic.canonical_name.trim().is_empty()
            || topic.canonical_name == topic.state_summary
        {
            topic.state_summary.clone()
        } else {
            format!("{}：{}", topic.canonical_name, topic.state_summary)
        };
        Ok(SnapshotEntry {
            topic_id: Some(topic.topic_id.clone()),
            kind,
            text,
            source_ids: self.source_ids(&topic.topic_id)?,
        })
    }

    fn plan_explicit(&self, evidence: &Evidence, topics: &[Topic]) -> IngestPlan {
        let content = evidence.content.clone();
        let existing = if let Some(topic_id) = &evidence.topic_id {
            topics.iter().find(|topic| &topic.topic_id == topic_id)
        } else {
            let needle = normalize(&content);
            topics.iter().find(|topic| {
                normalize(&topic.canonical_name) == needle
                    || topic.aliases.iter().any(|alias| normalize(alias) == needle)
            })
        };
        let ops = match existing {
            Some(topic) => vec![PlannedTopicOp::Merge {
                topic_id: topic.topic_id.clone(),
                state_summary: content.clone(),
                canonical_name: Some(content.clone()),
                alias: None,
                correct: true,
                statement: content,
                kind: Some(TopicKind::Preference),
                clear_aliases: true,
            }],
            None => vec![PlannedTopicOp::Create {
                topic_id: evidence.topic_id.clone().unwrap_or_else(new_topic_id),
                canonical_name: content.clone(),
                state_summary: content.clone(),
                kind: TopicKind::Preference,
                uncertain: false,
                statement: content,
            }],
        };
        IngestPlan { card: None, ops }
    }

    async fn plan_transcript(
        &self,
        evidence: &Evidence,
        card: &RelationCard,
        topics: &[Topic],
    ) -> Result<IngestPlan> {
        let ts = evidence.observed_at_ms;
        let turn = TurnPair {
            user: evidence.content.clone(),
            assistant: String::new(),
        };
        let extraction = extract::extract(self.llm(), card, &turn).await?;
        let new_card = RelationCard {
            profile: extract::merge_card_section(
                self.llm(),
                &card.profile,
                &extraction.profile_notes,
            )
            .await?,
            agent_model: extract::merge_card_section(
                self.llm(),
                &card.agent_model,
                &extraction.agent_model_notes,
            )
            .await?,
            relationship: extract::merge_card_section(
                self.llm(),
                &card.relationship,
                &extraction.relationship_notes,
            )
            .await?,
            updated_at: ts,
        };
        let card_update = (new_card != *card).then_some(PlannedCard { card: new_card });

        let mut working = topics.to_vec();
        let mut ops = Vec::new();
        for fact in &extraction.facts {
            let resolution = if let Some(topic_id) = &evidence.topic_id {
                if working.iter().any(|topic| &topic.topic_id == topic_id) {
                    PlannedResolution::Merge(topic_id.clone())
                } else {
                    return Err(MemoryError::Invalid(format!("未知 topic_id: {topic_id}")));
                }
            } else {
                self.plan_transcript_resolution(&working, &fact.topic_text)
                    .await?
            };
            match resolution {
                PlannedResolution::Merge(topic_id) => {
                    let index = working
                        .iter()
                        .position(|topic| topic.topic_id == topic_id)
                        .expect("resolution returned existing topic");
                    let current = working[index].state_summary.clone();
                    let correct = fact.action == FactAction::Correct;
                    let new_state = if correct {
                        fact.statement.clone()
                    } else {
                        extract::merge_state(self.llm(), &current, &fact.statement, fact.action)
                            .await?
                    };
                    let alias = if fact.topic_text != working[index].canonical_name
                        && !working[index].aliases.iter().any(|a| a == &fact.topic_text)
                    {
                        Some(fact.topic_text.clone())
                    } else {
                        None
                    };
                    working[index].state_summary = new_state.clone();
                    if let Some(alias) = &alias {
                        working[index].aliases.push(alias.clone());
                    }
                    working[index].last_discussed_at = working[index].last_discussed_at.max(ts);
                    working[index].n_times += 1;
                    ops.push(PlannedTopicOp::Merge {
                        topic_id,
                        state_summary: new_state,
                        canonical_name: None,
                        alias,
                        correct,
                        statement: fact.statement.clone(),
                        kind: None,
                        clear_aliases: false,
                    });
                }
                PlannedResolution::Create { uncertain } => {
                    let topic_id = new_topic_id();
                    working.push(Topic {
                        topic_id: topic_id.clone(),
                        canonical_name: fact.topic_text.clone(),
                        aliases: Vec::new(),
                        state_summary: fact.statement.clone(),
                        created_at: ts,
                        last_discussed_at: ts,
                        n_times: 1,
                        tier: Tier::Episodic,
                        kind: TopicKind::Topic,
                        weight: 1.0,
                        weight_updated_at_ms: ts,
                        activation_count: 0,
                        uncertain,
                    });
                    ops.push(PlannedTopicOp::Create {
                        topic_id,
                        canonical_name: fact.topic_text.clone(),
                        state_summary: fact.statement.clone(),
                        kind: TopicKind::Topic,
                        uncertain,
                        statement: fact.statement.clone(),
                    });
                }
            }
        }
        Ok(IngestPlan {
            card: card_update,
            ops,
        })
    }

    async fn plan_transcript_resolution(
        &self,
        topics: &[Topic],
        topic_text: &str,
    ) -> Result<PlannedResolution> {
        let needle = normalize(topic_text);
        if let Some(topic) = topics.iter().find(|topic| {
            normalize(&topic.canonical_name) == needle
                || topic.aliases.iter().any(|alias| normalize(alias) == needle)
        }) {
            return Ok(PlannedResolution::Merge(topic.topic_id.clone()));
        }
        let mut candidates: Vec<(String, String, String, f64)> = topics
            .iter()
            .map(|topic| {
                let mut best = bigram_similarity(topic_text, &topic.canonical_name);
                for alias in &topic.aliases {
                    best = best.max(bigram_similarity(topic_text, alias));
                }
                (
                    topic.topic_id.clone(),
                    topic.canonical_name.clone(),
                    topic.state_summary.clone(),
                    best,
                )
            })
            .filter(|(_, _, _, score)| *score > 0.15)
            .collect();
        candidates.sort_by(|a, b| b.3.total_cmp(&a.3));
        candidates.truncate(3);
        if candidates.is_empty() {
            return Ok(PlannedResolution::Create { uncertain: false });
        }
        let refs: Vec<(String, String, String)> = candidates
            .into_iter()
            .map(|(id, canonical, state, _)| (id, canonical, state))
            .collect();
        match extract::arbitrate(self.llm(), topic_text, &refs).await? {
            Some(topic_id) => Ok(PlannedResolution::Merge(topic_id)),
            None => Ok(PlannedResolution::Create { uncertain: true }),
        }
    }

    fn apply_plan(&self, evidence: &Evidence, plan: IngestPlan) -> Result<()> {
        let ts = evidence.observed_at_ms;
        let now = now_ms();
        self.with_tx(|tx| {
            let state: Option<String> = tx
                .query_row(
                    "SELECT state FROM ingest_events WHERE event_id = ?1",
                    [&evidence.event_id],
                    |row| row.get(0),
                )
                .optional()?;
            if state.as_deref() != Some("pending") {
                return Err(MemoryError::Invalid(format!(
                    "事件 {} 不在 pending 状态",
                    evidence.event_id
                )));
            }
            if let Some(card) = plan.card {
                tx.execute(
                    "UPDATE relation_card SET profile = ?1, agent_model = ?2, relationship = ?3, updated_at = ?4 WHERE id = 1",
                    params![
                        card.card.profile,
                        card.card.agent_model,
                        card.card.relationship,
                        card.card.updated_at
                    ],
                )?;
            }
            let mut boosted: HashSet<String> = HashSet::new();
            for op in plan.ops {
                match op {
                    PlannedTopicOp::Create {
                        topic_id,
                        canonical_name,
                        state_summary,
                        kind,
                        uncertain,
                        statement,
                    } => {
                        tx.execute(
                            "INSERT INTO topics
                               (topic_id, canonical_name, aliases, state_summary, created_at,
                                last_discussed_at, n_times, tier, kind, weight,
                                weight_updated_at_ms, activation_count, uncertain)
                             VALUES (?1, ?2, '[]', ?3, ?4, ?4, 1, 'episodic', ?5, 1.0, ?4, 0, ?6)",
                            params![
                                topic_id,
                                canonical_name,
                                state_summary,
                                ts,
                                kind.as_str(),
                                uncertain as i64
                            ],
                        )?;
                        insert_event(tx, &topic_id, &statement, ts)?;
                        link_source(tx, &topic_id, &evidence.event_id)?;
                    }
                    PlannedTopicOp::Merge {
                        topic_id,
                        state_summary,
                        canonical_name: new_canonical_name,
                        alias,
                        correct,
                        statement,
                        kind,
                        clear_aliases,
                    } => {
                        let row = tx
                            .query_row(
                                "SELECT tier, weight, weight_updated_at_ms, last_discussed_at,
                                        activation_count, n_times, canonical_name, aliases, kind
                                 FROM topics WHERE topic_id = ?1",
                                [&topic_id],
                                |row| {
                                    Ok((
                                        row.get::<_, String>(0)?,
                                        row.get::<_, f64>(1)?,
                                        row.get::<_, i64>(2)?,
                                        row.get::<_, i64>(3)?,
                                        row.get::<_, i64>(4)?,
                                        row.get::<_, i64>(5)?,
                                        row.get::<_, String>(6)?,
                                        row.get::<_, String>(7)?,
                                        row.get::<_, String>(8)?,
                                    ))
                                },
                            )
                            .optional()?;
                        let Some((
                            tier_text,
                            weight,
                            anchor,
                            last_discussed,
                            activation_count,
                            n_times,
                            canonical_name,
                            aliases_json,
                            kind_text,
                        )) = row
                        else {
                            return Err(MemoryError::Invalid(format!(
                                "未知 topic_id: {topic_id}"
                            )));
                        };
                        let tier = Tier::parse(&tier_text)?;
                        let mut existing_kind = TopicKind::parse(&kind_text)?;
                        if let Some(new_kind) = kind {
                            existing_kind = new_kind;
                        }
                        let effective = decayed_weight(weight, tier, anchor, ts);
                        let first_boost = boosted.insert(topic_id.clone());
                        let new_weight = if first_boost {
                            (effective * 1.1).min(1.0)
                        } else {
                            effective
                        };
                        let new_activation = if first_boost {
                            activation_count + 1
                        } else {
                            activation_count
                        };
                        let canonical_name = new_canonical_name.unwrap_or(canonical_name);
                        let mut aliases: Vec<String> = if clear_aliases {
                            Vec::new()
                        } else {
                            serde_json::from_str(&aliases_json).unwrap_or_default()
                        };
                        if !clear_aliases
                            && let Some(alias) = alias
                            && alias != canonical_name
                            && !aliases.contains(&alias)
                        {
                            aliases.push(alias);
                        }
                        if correct {
                            tx.execute(
                                "UPDATE events SET superseded = 1 WHERE topic_id = ?1 AND superseded = 0",
                                [&topic_id],
                            )?;
                        }
                        tx.execute(
                            "UPDATE topics SET state_summary = ?1, canonical_name = ?2,
                                               aliases = ?3, kind = ?4,
                                               last_discussed_at = ?5, n_times = ?6,
                                               weight = ?7, weight_updated_at_ms = ?8,
                                               activation_count = ?9
                             WHERE topic_id = ?10",
                            params![
                                state_summary,
                                canonical_name,
                                serde_json::to_string(&aliases)?,
                                existing_kind.as_str(),
                                last_discussed.max(ts),
                                n_times + 1,
                                new_weight,
                                anchor.max(ts),
                                new_activation,
                                topic_id
                            ],
                        )?;
                        insert_event(tx, &topic_id, &statement, ts)?;
                        link_source(tx, &topic_id, &evidence.event_id)?;
                    }
                }
            }
            tx.execute(
                "UPDATE ingest_events SET state = 'processed', last_error = NULL, updated_at_ms = ?1 WHERE event_id = ?2",
                params![now, evidence.event_id],
            )?;
            Ok(())
        })
    }

    fn claim_event(&self, evidence: &Evidence) -> Result<Claim> {
        let now = now_ms();
        self.with_tx(|tx| {
            let state: Option<String> = tx
                .query_row(
                    "SELECT state FROM ingest_events WHERE event_id = ?1",
                    [&evidence.event_id],
                    |row| row.get(0),
                )
                .optional()?;
            match state.as_deref() {
                Some("processed") => Ok(Claim::Duplicate),
                Some(_) => {
                    tx.execute(
                        "UPDATE ingest_events SET source_session = ?1, source_turn = ?2, source = ?3,
                                                 observed_at_ms = ?4, content = ?5, topic_id = ?6,
                                                 state = 'pending', attempts = attempts + 1,
                                                 last_error = NULL, updated_at_ms = ?7
                         WHERE event_id = ?8",
                        params![
                            evidence.source_session,
                            evidence.source_turn as i64,
                            evidence.source.as_str(),
                            evidence.observed_at_ms,
                            evidence.content,
                            evidence.topic_id,
                            now,
                            evidence.event_id
                        ],
                    )?;
                    Ok(Claim::Pending)
                }
                None => {
                    tx.execute(
                        "INSERT INTO ingest_events
                           (event_id, source_session, source_turn, source, observed_at_ms,
                            content, topic_id, state, attempts, created_at_ms, updated_at_ms)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'pending', 1, ?8, ?8)",
                        params![
                            evidence.event_id,
                            evidence.source_session,
                            evidence.source_turn as i64,
                            evidence.source.as_str(),
                            evidence.observed_at_ms,
                            evidence.content,
                            evidence.topic_id,
                            now
                        ],
                    )?;
                    Ok(Claim::Pending)
                }
            }
        })
    }

    fn record_ingest_error(&self, event_id: &str, message: &str) -> Result<()> {
        self.with_tx(|tx| {
            tx.execute(
                "UPDATE ingest_events SET last_error = ?1, updated_at_ms = ?2
                 WHERE event_id = ?3 AND state = 'pending'",
                params![message, now_ms(), event_id],
            )?;
            Ok(())
        })
    }
}

fn insert_event(
    tx: &rusqlite::Transaction<'_>,
    topic_id: &str,
    statement: &str,
    ts: i64,
) -> Result<()> {
    tx.execute(
        "INSERT INTO events (topic_id, statement, ts) VALUES (?1, ?2, ?3)",
        params![topic_id, statement, ts],
    )?;
    Ok(())
}

fn link_source(tx: &rusqlite::Transaction<'_>, topic_id: &str, event_id: &str) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO topic_sources (topic_id, event_id) VALUES (?1, ?2)",
        params![topic_id, event_id],
    )?;
    Ok(())
}

fn scrub_patterns(text: &str, patterns: &[String]) -> String {
    let mut out = text.to_string();
    for pattern in patterns {
        if !pattern.is_empty() {
            out = out.replace(pattern, "");
        }
    }
    out.trim()
        .trim_matches(|c: char| matches!(c, '，' | '。' | '；' | '、' | ' ' | ',' | ';'))
        .to_string()
}

fn validate_evidence(evidence: &Evidence) -> Result<()> {
    if evidence.event_id.trim().is_empty() {
        return Err(MemoryError::Invalid("event_id 不能为空".into()));
    }
    if evidence.content.trim().is_empty() {
        return Err(MemoryError::Invalid("content 不能为空".into()));
    }
    if evidence.observed_at_ms <= 0 {
        return Err(MemoryError::Invalid("observed_at_ms 必须为正".into()));
    }
    Ok(())
}
