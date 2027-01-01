//! 写路径（apply）：提取 → 编号消解 → 状态合并 → 落库（卡 diff 先行，事务原子）。
//!
//! 网络/LLM 规划在写锁之外进行：长时重试只持有 pipeline 串行锁，不持有数据库写锁，
//! 前台显式证据写入因此不会被后台抽取/摘要的网络重试阻塞。提交前校验快照未变，
//! 冲突时释放锁重新规划（有界重试）。

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use rusqlite::{OptionalExtension, params};

use crate::error::{MemoryError, Result};
use crate::extract;
use crate::store::{
    FactAction, MemoryStore, RelationCard, Tier, Topic, TopicKind, bigram_similarity,
    decay_topics_tx, decayed_weight, new_topic_id, normalize, now_ms,
};

/// 一轮对话（用户 + 助手文本）。
#[derive(Debug, Clone, PartialEq)]
pub struct TurnPair {
    /// 用户说了什么。
    pub user: String,
    /// 助手说了什么。
    pub assistant: String,
}

/// 编号消解结果。
#[derive(Debug, Clone, PartialEq)]
pub enum Resolution {
    /// 归并到既有主题。
    Merge(String),
    /// 新建主题（`uncertain` = LLM 不确定时的保守新建）。
    Create {
        /// 保守新建标记。
        uncertain: bool,
    },
}

/// apply 结果（测试与审计用）。
#[derive(Debug, Clone, PartialEq)]
pub struct ApplyOutcome {
    /// 处理的事实数。
    pub facts: usize,
    /// 新建主题数。
    pub created: usize,
    /// 归并主题数。
    pub merged: usize,
    /// 纠正数（旧陈述 superseded）。
    pub corrected: usize,
}

/// 并发冲突时的最大重新规划次数。
const MAX_PLAN_ATTEMPTS: usize = 3;

/// 一轮的待提交计划（LLM 阶段只产出计划，不写库）。
struct TurnPlan {
    card: RelationCard,
    ops: Vec<TurnTopicOp>,
}

enum TurnTopicOp {
    Create {
        topic_id: String,
        canonical_name: String,
        state_summary: String,
        uncertain: bool,
        statement: String,
    },
    Merge {
        topic_id: String,
        state_summary: String,
        alias: Option<String>,
        correct: bool,
        statement: String,
    },
}

impl MemoryStore {
    /// 写路径：每轮一次（卡 diff 先行 → 逐事实消解/合并 → 事件入账 → 衰减批处理）。
    ///
    /// LLM 调用全部发生在写锁之外；只在最终提交时短暂持有写锁，并在提交前确认
    /// 关系卡与主题快照没有被并发修改，否则释放锁重新规划。
    pub async fn apply_turn(&self, turn: &TurnPair, ts: i64) -> Result<ApplyOutcome> {
        let _pipeline = self.begin_pipeline().await;
        for _ in 0..MAX_PLAN_ATTEMPTS {
            let card = self.card()?;
            let topics = self.topics()?;
            let plan = self.build_turn_plan(&card, &topics, turn, ts).await?;
            let _write = self.begin_write().await;
            if self.card()? != card || self.topics()? != topics {
                drop(_write);
                continue;
            }
            return self.commit_turn_plan(plan, ts);
        }
        Err(MemoryError::Invalid(
            "记忆库并发更新频繁，apply_turn 未能安全提交".into(),
        ))
    }

    async fn build_turn_plan(
        &self,
        card: &RelationCard,
        topics: &[Topic],
        turn: &TurnPair,
        ts: i64,
    ) -> Result<TurnPlan> {
        // 1. 提取（LLM）
        let extraction = extract::extract(self.llm(), card, turn).await?;

        // 2. 卡 diff（LLM 合并各段；不落库）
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

        // 3. 逐事实：消解 → 合并/新建（全部在内存工作副本上规划）
        let mut working = topics.to_vec();
        let mut ops = Vec::new();
        for fact in &extraction.facts {
            let resolution = self.plan_resolution(&working, &fact.topic_text).await?;
            match resolution {
                Resolution::Merge(topic_id) => {
                    let Some(index) = working.iter().position(|topic| topic.topic_id == topic_id)
                    else {
                        // LLM 返回未知 id：按保守新建处理，避免向不存在的主题追加事件。
                        let new_id = new_topic_id();
                        working.push(Topic {
                            topic_id: new_id.clone(),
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
                            uncertain: true,
                        });
                        ops.push(TurnTopicOp::Create {
                            topic_id: new_id,
                            canonical_name: fact.topic_text.clone(),
                            state_summary: fact.statement.clone(),
                            uncertain: true,
                            statement: fact.statement.clone(),
                        });
                        continue;
                    };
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
                    ops.push(TurnTopicOp::Merge {
                        topic_id,
                        state_summary: new_state,
                        alias,
                        correct,
                        statement: fact.statement.clone(),
                    });
                }
                Resolution::Create { uncertain } => {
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
                    ops.push(TurnTopicOp::Create {
                        topic_id,
                        canonical_name: fact.topic_text.clone(),
                        state_summary: fact.statement.clone(),
                        uncertain,
                        statement: fact.statement.clone(),
                    });
                }
            }
        }

        Ok(TurnPlan {
            card: new_card,
            ops,
        })
    }

    /// 编号消解（写/读共用，解析器对称）：Stage 1 词法阻塞，Stage 2 LLM 仲裁。
    async fn plan_resolution(&self, topics: &[Topic], topic_text: &str) -> Result<Resolution> {
        let needle = normalize(topic_text);
        if let Some(topic) = topics.iter().find(|topic| {
            normalize(&topic.canonical_name) == needle
                || topic.aliases.iter().any(|alias| normalize(alias) == needle)
        }) {
            return Ok(Resolution::Merge(topic.topic_id.clone()));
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
            return Ok(Resolution::Create { uncertain: false });
        }
        let refs: Vec<(String, String, String)> = candidates
            .into_iter()
            .map(|(id, canonical, state, _)| (id, canonical, state))
            .collect();
        match extract::arbitrate(self.llm(), topic_text, &refs).await? {
            Some(topic_id) => Ok(Resolution::Merge(topic_id)),
            None => Ok(Resolution::Create { uncertain: true }),
        }
    }

    fn commit_turn_plan(&self, plan: TurnPlan, ts: i64) -> Result<ApplyOutcome> {
        let facts = plan.ops.len();
        let mut outcome = ApplyOutcome {
            facts,
            created: 0,
            merged: 0,
            corrected: 0,
        };
        self.with_tx(|tx| {
            tx.execute(
                "UPDATE relation_card SET profile = ?1, agent_model = ?2, relationship = ?3, updated_at = ?4 WHERE id = 1",
                params![
                    plan.card.profile,
                    plan.card.agent_model,
                    plan.card.relationship,
                    plan.card.updated_at
                ],
            )?;
            for op in &plan.ops {
                match op {
                    TurnTopicOp::Create {
                        topic_id,
                        canonical_name,
                        state_summary,
                        uncertain,
                        statement,
                    } => {
                        tx.execute(
                            "INSERT INTO topics
                               (topic_id, canonical_name, aliases, state_summary, created_at,
                                last_discussed_at, n_times, tier, kind, weight,
                                weight_updated_at_ms, activation_count, uncertain)
                             VALUES (?1, ?2, '[]', ?3, ?4, ?4, 1, 'episodic', 'topic', 1.0, ?4, 0, ?5)",
                            params![
                                topic_id,
                                canonical_name,
                                state_summary,
                                ts,
                                *uncertain as i64
                            ],
                        )?;
                        tx.execute(
                            "INSERT INTO events (topic_id, statement, ts) VALUES (?1, ?2, ?3)",
                            params![topic_id, statement, ts],
                        )?;
                        outcome.created += 1;
                    }
                    TurnTopicOp::Merge {
                        topic_id,
                        state_summary,
                        alias,
                        correct,
                        statement,
                    } => {
                        let row = tx
                            .query_row(
                                "SELECT tier, weight, weight_updated_at_ms, last_discussed_at
                                 FROM topics WHERE topic_id = ?1",
                                [topic_id],
                                |row| {
                                    Ok((
                                        row.get::<_, String>(0)?,
                                        row.get::<_, f64>(1)?,
                                        row.get::<_, i64>(2)?,
                                        row.get::<_, i64>(3)?,
                                    ))
                                },
                            )
                            .optional()?;
                        let Some((tier_text, weight, anchor, last)) = row else {
                            return Err(MemoryError::Invalid(format!(
                                "未知 topic_id: {topic_id}"
                            )));
                        };
                        let tier = Tier::parse(&tier_text)?;
                        let effective = decayed_weight(weight, tier, anchor, ts);
                        if *correct {
                            tx.execute(
                                "UPDATE events SET superseded = 1 WHERE topic_id = ?1 AND superseded = 0",
                                [topic_id],
                            )?;
                        }
                        tx.execute(
                            "UPDATE topics SET state_summary = ?1, last_discussed_at = ?2,
                                               n_times = n_times + 1, weight = ?3,
                                               weight_updated_at_ms = ?4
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
                            let mut aliases: Vec<String> =
                                serde_json::from_str(&aliases_json).unwrap_or_default();
                            if !aliases.iter().any(|existing| existing == alias) {
                                let canonical: String = tx.query_row(
                                    "SELECT canonical_name FROM topics WHERE topic_id = ?1",
                                    [topic_id],
                                    |row| row.get(0),
                                )?;
                                if alias != &canonical {
                                    aliases.push(alias.clone());
                                    tx.execute(
                                        "UPDATE topics SET aliases = ?1 WHERE topic_id = ?2",
                                        params![serde_json::to_string(&aliases)?, topic_id],
                                    )?;
                                }
                            }
                        }
                        tx.execute(
                            "INSERT INTO events (topic_id, statement, ts) VALUES (?1, ?2, ?3)",
                            params![topic_id, statement, ts],
                        )?;
                        if *correct {
                            outcome.corrected += 1;
                        } else {
                            outcome.merged += 1;
                        }
                    }
                }
            }
            decay_topics_tx(tx, ts)?;
            Ok(())
        })?;
        Ok(outcome)
    }

    /// 编号消解（公开读/写共用入口）：Stage 1 词法阻塞（canonical/alias 精确直通；
    /// bigram 近邻收候选）；Stage 2 LLM 仲裁（不确定 → 保守新建，假阴性可恢复）。
    pub async fn resolve_topic(&self, topic_text: &str) -> Result<Resolution> {
        let topics = self.topics()?;
        self.plan_resolution(&topics, topic_text).await
    }

    /// 会话末慢消化（推断层，M3）：统计 + 转录头 → 卡三段注记 → 合并落库。
    ///
    /// 慢路径与快提取是**不同机制**：输入是统计（地面真值）+ 转录，输出只进关系卡，
    /// 高门槛保守（不确定不写）。转录超长时只取头部（确定性截断，非 LLM 压缩）。
    ///
    /// 开始前把待处理摘要持久化（进程退出/崩溃/超时后保留），成功后在同一事务里
    /// 删除；失败时记录尝试次数与错误，供下次启动补偿。
    pub async fn digest(&self, transcript: &str, ts: i64) -> Result<()> {
        if !has_content(transcript) {
            return Ok(());
        }
        let head = truncate_chars(transcript, DIGEST_TRANSCRIPT_CAP);
        let key = pending_digest_key(&head, ts);
        self.enqueue_pending_digest(&key, &head, ts)?;
        self.run_pending_digest(&key, &head, ts).await.map(|_| ())
    }

    /// Queue new session messages exactly once across idle hooks and shutdown.
    /// The cursor tracks durable enqueue, including work awaiting recovery.
    pub async fn digest_session(
        &self,
        session: &str,
        created: u64,
        lines: Vec<(u64, String)>,
        ts: i64,
    ) -> Result<()> {
        if lines.is_empty() {
            return Ok(());
        }
        let cursor = format!("digest_cursor:{created}:{session}");
        let queued=self.with_tx(|tx|{
            let after:u64=tx.query_row("SELECT COALESCE((SELECT value FROM session_state WHERE key=?1),'0')",[&cursor],|r|r.get::<_,String>(0))?.parse().map_err(|_|MemoryError::Invalid("摘要进度无效".into()))?;
            let mut end=after;
            let mut chunks=Vec::new();
            let mut text=String::new();
            let mut chars=0;
            for (seq,line) in &lines{
                if *seq<=after||!has_content(line){continue;}
                let n=line.chars().count();
                if !text.is_empty() && chars+n+1>DIGEST_TRANSCRIPT_CAP {
                    chunks.push((end,std::mem::take(&mut text)));chars=0;
                }
                if !text.is_empty(){text.push('\n');chars+=1;}
                text.push_str(line); chars += n; end = *seq;
            }
            if end==after{return Ok(Vec::new());}
            chunks.push((end,text));
            let mut queued=Vec::new();
            let now=now_ms();
            for (index,(seq,text)) in chunks.into_iter().enumerate(){
                let head=truncate_chars(&text,DIGEST_TRANSCRIPT_CAP);
                let key=pending_digest_key(&cursor,seq as i64);
                tx.execute("INSERT INTO pending_digests(request_key,transcript,ts,attempts,last_error,created_at_ms,updated_at_ms) VALUES(?1,?2,?3,0,NULL,?4,?5)",params![key,head,ts,now,now+index as i64])?;
                queued.push((key,head));
            }
            tx.execute("INSERT INTO session_state(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",params![cursor,end.to_string()])?;
            Ok(queued)
        })?;
        for (key, text) in queued {
            self.run_pending_digest(&key, &text, ts).await?;
        }
        Ok(())
    }

    fn enqueue_pending_digest(&self, key: &str, transcript: &str, ts: i64) -> Result<()> {
        let now = now_ms();
        self.with_tx(|tx| {
            tx.execute(
                "INSERT INTO pending_digests
                   (request_key, transcript, ts, attempts, last_error, created_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, 0, NULL, ?4, ?4)
                 ON CONFLICT(request_key) DO UPDATE SET
                   transcript = excluded.transcript,
                   ts = excluded.ts,
                   updated_at_ms = excluded.updated_at_ms",
                params![key, transcript, ts, now],
            )?;
            Ok(())
        })
    }

    fn record_pending_digest_error(&self, key: &str, message: &str) {
        let _ = self.with_tx(|tx| {
            tx.execute(
                "UPDATE pending_digests SET attempts = attempts + 1, last_error = ?1,
                                            updated_at_ms = ?2 WHERE request_key = ?3",
                params![message, now_ms(), key],
            )?;
            Ok(())
        });
    }

    async fn run_pending_digest(&self, key: &str, transcript: &str, ts: i64) -> Result<bool> {
        let _pipeline = self.begin_pipeline().await;
        // Another worker may have applied or cancelled the snapshot while we waited.
        if !self.with_tx(|tx| {
            Ok(tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pending_digests WHERE request_key=?1)",
                [key],
                |row| row.get::<_, bool>(0),
            )?)
        })? {
            return Ok(false);
        }
        if !has_content(transcript) {
            self.with_tx(|tx| {
                tx.execute("DELETE FROM pending_digests WHERE request_key=?1", [key])?;
                Ok(())
            })?;
            return Ok(false);
        }
        let result = async {
            for _ in 0..MAX_PLAN_ATTEMPTS {
                let card = self.card()?;
                let stats = self.conversation_stats()?;
                let head = truncate_chars(transcript, DIGEST_TRANSCRIPT_CAP);
                let notes = extract::digest_notes(self.llm(), &card, &stats, &head).await?;
                let merged = RelationCard {
                    profile: extract::merge_card_section(
                        self.llm(),
                        &card.profile,
                        &notes.profile,
                    )
                    .await?,
                    agent_model: extract::merge_card_section(
                        self.llm(),
                        &card.agent_model,
                        &notes.agent_model,
                    )
                    .await?,
                    relationship: extract::merge_card_section(
                        self.llm(),
                        &card.relationship,
                        &notes.relationship,
                    )
                    .await?,
                    updated_at: ts,
                };
                let _write = self.begin_write().await;
                if self.card()? != card {
                    drop(_write);
                    continue;
                }
                self.with_tx(|tx| {
                    let removed = tx.execute(
                        "DELETE FROM pending_digests WHERE request_key = ?1",
                        [key],
                    )?;
                    if removed == 0 {
                        return Err(MemoryError::Invalid("摘要任务已被取消".into()));
                    }
                    tx.execute(
                        "UPDATE relation_card SET profile = ?1, agent_model = ?2, relationship = ?3, updated_at = ?4 WHERE id = 1",
                        params![
                            merged.profile,
                            merged.agent_model,
                            merged.relationship,
                            merged.updated_at
                        ],
                    )?;
                    decay_topics_tx(tx, ts)?;
                    Ok(())
                })?;
                return Ok(true);
            }
            Err(MemoryError::Invalid(
                "摘要提交并发冲突，稍后重试".into(),
            ))
        }
        .await;
        if let Err(error) = &result {
            self.record_pending_digest_error(key, &error.to_string());
        }
        result
    }

    /// 启动补偿：逐条重放持久化的待处理摘要；成功一条删除一条，失败保留并记录错误。
    /// 返回本次成功补偿的条数。
    pub async fn digest_pending(&self) -> Result<usize> {
        let rows: Vec<(String, String, i64)> = self.with_tx(|tx| {
            let mut statement = tx.prepare(
                "SELECT request_key, transcript, ts FROM pending_digests ORDER BY created_at_ms, request_key LIMIT 8",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?))
            })?;
            rows.collect::<std::result::Result<Vec<_>, _>>()
                .map_err(Into::into)
        })?;
        let mut applied = 0usize;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        for (key, transcript, ts) in rows {
            match tokio::time::timeout_at(deadline, self.run_pending_digest(&key, &transcript, ts))
                .await
            {
                Ok(Ok(true)) => applied += 1,
                Ok(Ok(false)) => {}
                Err(_) => break,
                Ok(Err(MemoryError::Llm(e))) if e.code == cos_llm::LlmErrorCode::Auth => break,
                Ok(Err(_)) => eprintln!("[memory] 摘要补偿失败，已保留待处理记录"),
            }
        }
        Ok(applied)
    }

    /// 当前持久化的待处理摘要条数（诊断/测试用）。
    pub fn pending_digest_count(&self) -> Result<i64> {
        self.with_tx(|tx| {
            let count: i64 =
                tx.query_row("SELECT COUNT(*) FROM pending_digests", [], |row| row.get(0))?;
            Ok(count)
        })
    }

    /// 上下文滚动压缩（读路径旁路，M3）：旧摘要 + 新增对话 → 新摘要。
    pub async fn compress_context(&self, old_summary: &str, dialog: &str) -> Result<String> {
        extract::compress_dialog(self.llm(), old_summary, dialog).await
    }
}

/// digest 转录头上限（字符）。
const DIGEST_TRANSCRIPT_CAP: usize = 12_000;

fn has_content(text: &str) -> bool {
    text.lines().map(str::trim).any(|line| {
        if line
            .strip_prefix("— turn ")
            .and_then(|v| v.strip_suffix(" —"))
            .is_some_and(|n| n.parse::<u32>().is_ok())
        {
            return false;
        }
        !matches!(line, "" | "用户:" | "助手:")
    })
}

fn pending_digest_key(transcript: &str, ts: i64) -> String {
    let mut hasher = DefaultHasher::new();
    transcript.hash(&mut hasher);
    ts.hash(&mut hasher);
    format!("digest-{:016x}", hasher.finish())
}

/// 确定性截断（超长转录只取头部 + 省略标记）。
fn truncate_chars(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let head: String = text.chars().take(max).collect();
    format!("{head}\n…（转录过长，已截断）")
}

/// 由事件重建 turn pair（插件侧从会话日志投影）。
pub fn turn_pair_from_text(user: impl Into<String>, assistant: impl Into<String>) -> TurnPair {
    TurnPair {
        user: user.into(),
        assistant: assistant.into(),
    }
}
