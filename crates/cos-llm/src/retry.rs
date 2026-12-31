//! 请求层**指数退避**：首片未出前失败，等一会儿再打一次。
//!
//! 为什么在适配器外面再包一层：内置适配器内部只有「流式失败 → 立刻非流式」的
//! 一次兜底（见 `openai.rs::run_request`），没有等待；偶发断网 / 代理抖动时两次
//! 请求落在同一个故障窗口里，整轮直接失败。退避必须发生在**请求层**——放到 turn
//! 层重试会把已经跑过的工具再跑一遍。
//!
//! 边界：
//! - **只在首片未出时重试**。已经流出正文再重来会重复内容（消费方已经上屏/入账）；
//! - 只重试 [`LlmError::is_retryable`] 的错误（服务端 / 限流 / 网络 / 未分类）；
//!   鉴权、配额、参数、协议错误重试不会改善；
//! - 空流也按可重试处理（网关偶发只回 usage、不送内容分片）；
//! - 退避：500ms、1s、2s… 指数增长，带 ±20% 随机抖动，封顶 `max_delay`；
//! - [`ProviderFacts::retry_after_ms`]（429 等）优先并原样遵循，不叠加抖动；
//! - 总等待有 `max_total_delay` 预算，避免退出或关停时被重试拖住；
//!   单次请求最多 10 次重试（总尝试 11 次，含首次）。
//!
//! 与 [`FallbackAdapter`](crate::FallbackAdapter) 的组合由调用方决定顺序：
//! `RetryAdapter::new(FallbackAdapter, …)` = 整条链失败后等待再试整条链；
//! `FallbackAdapter::new(vec![RetryAdapter(主), RetryAdapter(备)])` = 每个提供商
//! 各自重试后再切换。两种语义都成立，别同时套两层（attempts 会相乘）。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;

use crate::{InputContent, LlmAdapter, LlmError, LlmErrorCode, LlmRequest, LlmStream};

/// 重试策略（次数含首次；延迟按 `base * 2^(n-1)` 递增并叠加随机抖动，封顶 `max_delay`）。
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// 总尝试次数（含首次）；默认 11 = 最多重试 10 次。
    pub max_attempts: u32,
    /// 第一次重试前的等待。
    pub base_delay: Duration,
    /// 单次等待上限（Retry-After 显式要求更长时以服务端为准）。
    pub max_delay: Duration,
    /// 抖动比例（0.2 = ±20%）；0 = 关闭抖动，便于测试。
    pub jitter_ratio: f64,
    /// 一次请求累计退避等待的总预算；超出后停止重试并交付最后的错误。
    pub max_total_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        // 500ms / 1s / 2s ... 最多重试 10 次；总等待上限 120s（单次 16s 封顶）。
        Self {
            max_attempts: 11,
            base_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(10),
            jitter_ratio: 0.2,
            max_total_delay: Duration::from_secs(120),
        }
    }
}

impl RetryPolicy {
    /// 第 `attempt` 次失败后要等多久（`attempt` 从 1 起：0.5s、1s、2s…）。
    ///
    /// 服务端给出 Retry-After 时原样遵循，不叠加抖动；否则使用指数退避 + ±抖动。
    pub fn delay(&self, attempt: u32, error: &LlmError) -> Duration {
        if let Some(millis) = error.facts.as_ref().and_then(|facts| facts.retry_after_ms) {
            return Duration::from_millis(millis);
        }
        let exponent = attempt.saturating_sub(1).min(10);
        let backoff = self
            .base_delay
            .saturating_mul(2u32.saturating_pow(exponent))
            .min(self.max_delay);
        let jitter = 1.0 + self.jitter_ratio.clamp(-1.0, 1.0) * (2.0 * random_unit() - 1.0);
        backoff.mul_f64(jitter.max(0.0)).min(self.max_delay)
    }
}

/// 无依赖的轻量随机数（0..1；用于退避抖动，不用于安全场景）。
fn random_unit() -> f64 {
    static STATE: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let mut x = STATE.fetch_add(nanos ^ 0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    let bits = x.wrapping_mul(0x2545_F491_4F6C_DD1D);
    (bits >> 11) as f64 / ((1u64 << 53) as f64)
}

/// 带指数退避的适配器包装。
pub struct RetryAdapter {
    inner: Arc<dyn LlmAdapter>,
    policy: RetryPolicy,
}

impl RetryAdapter {
    /// 包装一个适配器。
    pub fn new(inner: Arc<dyn LlmAdapter>, policy: RetryPolicy) -> Self {
        Self { inner, policy }
    }

    /// 当前策略。
    pub fn policy(&self) -> RetryPolicy {
        self.policy
    }
}

impl LlmAdapter for RetryAdapter {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn input_content(&self) -> &[InputContent] {
        self.inner.input_content()
    }

    fn stream(&self, request: &LlmRequest) -> LlmStream {
        self.stream_inner(request, None)
    }

    fn stream_with_cancel(
        &self,
        request: &LlmRequest,
        cancel: Option<Arc<AtomicBool>>,
    ) -> LlmStream {
        self.stream_inner(request, cancel)
    }
}

impl RetryAdapter {
    fn stream_inner(&self, request: &LlmRequest, cancel: Option<Arc<AtomicBool>>) -> LlmStream {
        let inner = self.inner.clone();
        let request = request.clone();
        let policy = self.policy;
        Box::pin(futures::stream::unfold(
            (
                Phase::Fresh { attempt: 1 },
                inner,
                request,
                policy,
                Duration::ZERO,
            ),
            move |(phase, adapter, request, policy, mut waited)| {
                let cancel = cancel.clone();
                async move {
                    let mut phase = phase;
                    loop {
                        match phase {
                            Phase::Fresh { attempt } => {
                                phase = Phase::Active {
                                    attempt,
                                    sent: 0,
                                    stream: adapter.stream(&request),
                                };
                            }
                            Phase::Active {
                                attempt,
                                sent,
                                mut stream,
                            } => match stream.next().await {
                                Some(Ok(chunk)) => {
                                    // 已经出片：之后再失败也不重试（避免重复内容）
                                    let keep = Phase::Active {
                                        attempt,
                                        sent: sent + 1,
                                        stream,
                                    };
                                    return Some((
                                        Ok(chunk),
                                        (keep, adapter, request, policy, waited),
                                    ));
                                }
                                Some(Err(error)) => {
                                    if sent == 0
                                        && attempt < policy.max_attempts
                                        && error.is_retryable()
                                    {
                                        let delay = policy.delay(attempt, &error);
                                        let server_too_long = error
                                            .facts
                                            .as_ref()
                                            .and_then(|facts| facts.retry_after_ms)
                                            .is_some_and(|millis| {
                                                Duration::from_millis(millis) > policy.max_delay
                                            });
                                        if server_too_long {
                                            return Some((
                                                Err(retried_error(
                                                    error,
                                                    attempt,
                                                    Some(
                                                        "服务端要求的 Retry-After 超过最大退避上限，未继续重试",
                                                    ),
                                                )),
                                                (Phase::Done, adapter, request, policy, waited),
                                            ));
                                        }
                                        if waited.saturating_add(delay) <= policy.max_total_delay {
                                            phase = Phase::Wait {
                                                attempt: attempt + 1,
                                                delay,
                                            };
                                        } else {
                                            return Some((
                                                Err(retried_error(
                                                    error,
                                                    attempt,
                                                    Some("重试总时间预算已用尽"),
                                                )),
                                                (Phase::Done, adapter, request, policy, waited),
                                            ));
                                        }
                                    } else {
                                        return Some((
                                            Err(retried_error(error, attempt, None)),
                                            (Phase::Done, adapter, request, policy, waited),
                                        ));
                                    }
                                }
                                None if sent == 0 => {
                                    let error = LlmError::new(
                                        LlmErrorCode::Other,
                                        "空响应流（未产出任何内容）",
                                    );
                                    if attempt < policy.max_attempts {
                                        let delay = policy.delay(attempt, &error);
                                        if waited.saturating_add(delay) <= policy.max_total_delay {
                                            phase = Phase::Wait {
                                                attempt: attempt + 1,
                                                delay,
                                            };
                                        } else {
                                            return Some((
                                                Err(retried_error(
                                                    error,
                                                    attempt,
                                                    Some("重试总时间预算已用尽"),
                                                )),
                                                (Phase::Done, adapter, request, policy, waited),
                                            ));
                                        }
                                    } else {
                                        return Some((
                                            Err(retried_error(error, attempt, None)),
                                            (Phase::Done, adapter, request, policy, waited),
                                        ));
                                    }
                                }
                                None => return None,
                            },
                            Phase::Wait { attempt, delay } => {
                                if !sleep_or_cancel(delay, cancel.as_deref()).await {
                                    let error = LlmError::new(
                                        LlmErrorCode::Other,
                                        "请求已取消，中止退避重试",
                                    );
                                    return Some((
                                        Err(error),
                                        (Phase::Done, adapter, request, policy, waited),
                                    ));
                                }
                                waited = waited.saturating_add(delay);
                                phase = Phase::Fresh { attempt };
                            }
                            Phase::Done => return None,
                        }
                    }
                }
            },
        ))
    }
}

/// 退避等待期间轮询取消标志（约 50ms 粒度），保证退出/取消不必等完整退避时间。
async fn sleep_or_cancel(delay: Duration, cancel: Option<&AtomicBool>) -> bool {
    let deadline = tokio::time::Instant::now() + delay;
    loop {
        if cancel.is_some_and(|flag| flag.load(Ordering::Acquire)) {
            return false;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return true;
        }
        let step = (deadline - now).min(Duration::from_millis(50));
        tokio::time::sleep(step).await;
    }
}

/// 最终失败时把「退避重试过几次 / 是否耗尽预算」写进错误文本。
fn retried_error(mut error: LlmError, attempt: u32, note: Option<&str>) -> LlmError {
    let mut notes = Vec::new();
    if attempt > 1 {
        notes.push(format!("已退避重试 {} 次", attempt - 1));
    }
    if let Some(note) = note {
        notes.push(note.to_string());
    }
    if !notes.is_empty() {
        error.message = format!("{}（{}）", error.message, notes.join("，"));
    }
    error
}

/// 一次请求的状态机（`Fresh → Active → Wait → …`；`Done` = 错误已交付）。
enum Phase {
    /// 还没发出这一次请求。
    Fresh { attempt: u32 },
    /// 正在读这一次请求的流。
    Active {
        attempt: u32,
        /// 这次请求已交付的分片数（> 0 后不再重试）。
        sent: usize,
        stream: LlmStream,
    },
    /// 退避等待后重发。
    Wait { attempt: u32, delay: Duration },
    /// 终态：错误已经交付，下一次 poll 结束流。
    Done,
}
