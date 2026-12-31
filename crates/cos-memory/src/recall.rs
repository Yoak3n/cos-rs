//! 读路径（recall）：Mode A 话题检索（词法 + 激活 + 近因）与 Mode B 时间检索。

use crate::error::Result;
use crate::store::{MemoryStore, Tier, Topic, TopicKind, bigram_similarity};

/// 召回命中（结构化返回：topic/state/when/n_times/confidence）。
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryHit {
    /// 主题 id。
    pub topic_id: String,
    /// 规范名。
    pub canonical_name: String,
    /// 当前状态。
    pub state_summary: String,
    /// 最近讨论（epoch 毫秒）。
    pub last_discussed_at: i64,
    /// 讨论次数。
    pub n_times: i64,
    /// 分层。
    pub tier: Tier,
    /// 置信度（匹配得分，0-1）。
    pub confidence: f64,
    /// 人性化"什么时候"（如"两周前"）。
    pub when: String,
}

/// Mode A 召回结果。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RecallOutcome {
    /// 命中（按得分降序）。
    pub hits: Vec<MemoryHit>,
    /// 是否诚实出口（无相关记忆）。
    pub none: bool,
}

/// Mode B 时间检索饲料（主动性燃料）。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ModeBFeed {
    /// 最近 N 天讨论过的主题。
    pub recent: Vec<MemoryHit>,
    /// 今天讨论过的主题数。
    pub today_count: usize,
    /// 未完成承诺（M2 接 promises 表后填充）。
    pub open_promises: Vec<String>,
}

impl MemoryStore {
    /// Mode A 话题检索：`score = lexical × activation × recency`，命中即唤醒（激活+1、时间刷新、权重恢复）。
    ///
    /// 兼容保留：**有写入副作用**（先 `apply_decay`，命中的话题会 `activate`）。
    /// 自动注入、重连、摘要、普通查询请改用纯读的 [`Self::peek_at`]。
    pub async fn recall(&self, query: &str, limit: usize) -> Result<RecallOutcome> {
        let ts = crate::store::now_ms();
        self.apply_decay(ts)?;

        let mut scored: Vec<(MemoryHit, f64)> = Vec::new();
        for topic in self.topics()? {
            if let Some(pair) = score_topic(&topic, query, ts, false) {
                scored.push(pair);
            }
        }
        scored.sort_by(|a, b| b.1.total_cmp(&a.1));
        scored.truncate(limit);

        // 唤醒：命中即激活 + 时间刷新 + 权重恢复（设计 §2.2/§5）
        for (hit, _) in &scored {
            self.activate(&hit.topic_id, ts)?;
        }

        let none = scored.is_empty();
        Ok(RecallOutcome {
            hits: scored.into_iter().map(|(hit, _)| hit).collect(),
            none,
        })
    }

    /// 纯读检索（不结算、不激活、不改任何行）：前台排序在相关性基础上乘有效权重，
    /// 并过滤已低于遗忘阈值、尚未被维护任务清理的话题。无命中保留诚实出口。
    pub fn peek_at(&self, query: &str, limit: usize, ts: i64) -> Result<RecallOutcome> {
        self.peek_filtered(query, limit, ts, None)
    }

    /// 纯读检索（可限定主题类别；snapshot 用于只取普通话题）。
    pub(crate) fn peek_filtered(
        &self,
        query: &str,
        limit: usize,
        ts: i64,
        kind: Option<TopicKind>,
    ) -> Result<RecallOutcome> {
        let mut scored: Vec<(MemoryHit, f64)> = Vec::new();
        for topic in self.topics()? {
            if kind.is_some_and(|kind| topic.kind != kind) {
                continue;
            }
            if let Some(pair) = score_topic(&topic, query, ts, true) {
                scored.push(pair);
            }
        }
        scored.sort_by(|a, b| b.1.total_cmp(&a.1));
        scored.truncate(limit);
        let none = scored.is_empty();
        Ok(RecallOutcome {
            hits: scored.into_iter().map(|(hit, _)| hit).collect(),
            none,
        })
    }

    /// Mode B 时间检索：最近 N 天经历、今天事件、未完成承诺（不做文本匹配）。
    pub fn recent_feed(&self, days: i64, ts: i64) -> Result<ModeBFeed> {
        let topics = self.topics()?;
        let alive = |topic: &Topic| topic.effective_weight_at(ts) >= topic.tier.forget_threshold();
        let window = ts - days * 86_400_000;
        let mut recent: Vec<MemoryHit> = topics
            .iter()
            .filter(|topic| alive(topic) && topic.last_discussed_at >= window)
            .map(|topic| MemoryHit {
                when: humanize(ts.saturating_sub(topic.last_discussed_at).max(0)),
                topic_id: topic.topic_id.clone(),
                canonical_name: topic.canonical_name.clone(),
                state_summary: topic.state_summary.clone(),
                last_discussed_at: topic.last_discussed_at,
                n_times: topic.n_times,
                tier: topic.tier,
                confidence: 1.0,
            })
            .collect();
        recent.sort_by_key(|hit| std::cmp::Reverse(hit.last_discussed_at));

        let day_start = ts - (ts % 86_400_000);
        let today_count = topics
            .iter()
            .filter(|topic| alive(topic) && topic.last_discussed_at >= day_start)
            .count();

        Ok(ModeBFeed {
            recent,
            today_count,
            open_promises: Vec::new(), // M2：promises 表接线后填充
        })
    }
}

/// 共用排序函数：相关性（规范名/别名/状态摘要 bigram）× 激活 × 近因；
/// `use_effective_weight` = true 时再乘锚点到 `ts` 的有效权重，并过滤低于遗忘阈值的话题。
/// 排名分只用于排序，不是概率。
fn score_topic(
    topic: &Topic,
    query: &str,
    ts: i64,
    use_effective_weight: bool,
) -> Option<(MemoryHit, f64)> {
    let effective_weight = topic.effective_weight_at(ts);
    if use_effective_weight && effective_weight < topic.tier.forget_threshold() {
        return None;
    }
    let name_sim = bigram_similarity(query, &topic.canonical_name).max(
        topic
            .aliases
            .iter()
            .map(|alias| bigram_similarity(query, alias))
            .fold(0.0, f64::max),
    );
    let state_sim = bigram_similarity(query, &topic.state_summary);
    let semantic = 0.7 * name_sim + 0.3 * state_sim;
    if semantic < 0.05 {
        return None; // 低于阈值不参与（诚实出口）
    }
    let activation = 1.0 + 0.5 * topic.activation_count as f64;
    let days = ts.saturating_sub(topic.last_discussed_at).max(0) as f64 / 86_400_000.0;
    let recency = (-0.15 * days).exp();
    let mut score = semantic * activation * recency;
    if use_effective_weight {
        score *= effective_weight;
    }
    let hit = MemoryHit {
        topic_id: topic.topic_id.clone(),
        canonical_name: topic.canonical_name.clone(),
        state_summary: topic.state_summary.clone(),
        last_discussed_at: topic.last_discussed_at,
        n_times: topic.n_times,
        tier: topic.tier,
        confidence: score,
        when: humanize(ts.saturating_sub(topic.last_discussed_at).max(0)),
    };
    Some((hit, score))
}

/// 人性化时间："刚刚 / N 分钟前 / N 小时前 / N 天前 / N 周前 / N 个月前"。
pub(crate) fn humanize(age_ms: i64) -> String {
    let minutes = age_ms / 60_000;
    let hours = minutes / 60;
    let days = hours / 24;
    let weeks = days / 7;
    if minutes < 1 {
        "刚刚".into()
    } else if minutes < 60 {
        format!("{minutes} 分钟前")
    } else if hours < 24 {
        format!("{hours} 小时前")
    } else if days < 7 {
        format!("{days} 天前")
    } else if days < 30 {
        format!("{weeks} 周前")
    } else {
        format!("{} 个月前", days / 30)
    }
}
