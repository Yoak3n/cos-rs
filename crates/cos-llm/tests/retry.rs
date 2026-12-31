//! `RetryAdapter` 的触发条件与边界：首片未出才重试、可重试错误才重试、
//! 出片后不重来、次数用尽后原样交付错误。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cos_llm::{
    ChunkDelta, LlmAdapter, LlmError, LlmErrorCode, LlmRequest, LlmStream, Message, ProviderFacts,
    RetryAdapter, RetryPolicy, StreamChunk,
};
use futures::StreamExt;

fn text_chunk(text: &str) -> StreamChunk {
    StreamChunk {
        delta: ChunkDelta::Text {
            text: text.to_string(),
        },
        usage: None,
    }
}

/// 脚本化适配器：按脚本依次交付「失败 / 一堆分片 / 先分片后失败」。
enum Step {
    Fails(LlmError),
    Yields(Vec<StreamChunk>),
    YieldsThenFails(Vec<StreamChunk>, LlmError),
}

struct ScriptAdapter {
    steps: Mutex<VecDeque<Step>>,
    calls: AtomicUsize,
}

impl ScriptAdapter {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl LlmAdapter for ScriptAdapter {
    fn id(&self) -> &str {
        "script"
    }

    fn stream(&self, _request: &LlmRequest) -> LlmStream {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Step::Yields(Vec::new()));
        match step {
            Step::Fails(error) => Box::pin(futures::stream::once(async move { Err(error) })),
            Step::Yields(chunks) => Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))),
            Step::YieldsThenFails(chunks, error) => {
                let head = futures::stream::iter(chunks.into_iter().map(Ok));
                Box::pin(head.chain(futures::stream::once(async move { Err(error) })))
            }
        }
    }
}

fn request() -> LlmRequest {
    LlmRequest {
        system: None,
        messages: vec![Message::User(cos_llm::UserMessage::new("hi"))],
        tools: Vec::new(),
    }
}

fn fast() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 3,
        base_delay: Duration::ZERO,
        max_delay: Duration::ZERO,
        jitter_ratio: 0.0,
        max_total_delay: Duration::from_secs(3600),
    }
}

#[tokio::test]
async fn retries_network_errors_before_the_first_chunk() {
    let adapter = ScriptAdapter::new(vec![
        Step::Fails(LlmError::new(LlmErrorCode::Network, "连接断了")),
        Step::Fails(LlmError::new(LlmErrorCode::Network, "还没好")),
        Step::Yields(vec![text_chunk("正文")]),
    ]);
    let retry = RetryAdapter::new(adapter.clone(), fast());
    let chunks: Vec<_> = retry.stream(&request()).collect().await;
    assert_eq!(adapter.calls(), 3, "两次失败后应第三次成功");
    assert_eq!(chunks.len(), 1, "只把成功那次的正文交出去");
    assert!(
        matches!(&chunks[0], Ok(StreamChunk { delta: ChunkDelta::Text { text }, .. }) if text == "正文")
    );
}

#[tokio::test]
async fn does_not_retry_after_a_chunk_was_delivered() {
    let adapter = ScriptAdapter::new(vec![Step::YieldsThenFails(
        vec![text_chunk("已经上屏")],
        LlmError::new(LlmErrorCode::Network, "中途断"),
    )]);
    let retry = RetryAdapter::new(adapter.clone(), fast());
    let chunks: Vec<_> = retry.stream(&request()).collect().await;
    assert_eq!(adapter.calls(), 1, "已经出片就不能重来（会重复内容）");
    assert!(chunks[0].is_ok());
    assert!(chunks.last().unwrap().is_err());
}

#[tokio::test]
async fn does_not_retry_non_retryable_errors() {
    let adapter = ScriptAdapter::new(vec![Step::Fails(LlmError::new(LlmErrorCode::Auth, "401"))]);
    let retry = RetryAdapter::new(adapter.clone(), fast());
    let chunks: Vec<_> = retry.stream(&request()).collect().await;
    assert_eq!(adapter.calls(), 1, "鉴权失败重试不会改善");
    assert!(matches!(&chunks[0], Err(error) if error.code == LlmErrorCode::Auth));
}

#[tokio::test]
async fn does_not_retry_bad_request_errors() {
    let adapter = ScriptAdapter::new(vec![Step::Fails(LlmError::http(
        LlmErrorCode::InvalidRequest,
        400,
        "HTTP 400（请求参数/模型配置有误）",
    ))]);
    let retry = RetryAdapter::new(adapter.clone(), fast());
    let chunks: Vec<_> = retry.stream(&request()).collect().await;
    assert_eq!(adapter.calls(), 1, "400 参数错误重试不会改善");
    assert!(matches!(&chunks[0], Err(error) if error.code == LlmErrorCode::InvalidRequest));
}

#[tokio::test]
async fn retries_server_errors_up_to_ten_times() {
    let mut steps: Vec<Step> = (0..10)
        .map(|_| Step::Fails(LlmError::new(LlmErrorCode::Server, "503")))
        .collect();
    steps.push(Step::Yields(vec![text_chunk("最终成功")]));
    let adapter = ScriptAdapter::new(steps);
    let policy = RetryPolicy {
        max_attempts: 11,
        base_delay: Duration::ZERO,
        max_delay: Duration::ZERO,
        jitter_ratio: 0.0,
        max_total_delay: Duration::from_secs(3600),
    };
    let retry = RetryAdapter::new(adapter.clone(), policy);
    let chunks: Vec<_> = retry.stream(&request()).collect().await;
    assert_eq!(adapter.calls(), 11, "首次 + 10 次重试");
    assert_eq!(chunks.len(), 1);
    assert!(
        matches!(&chunks[0], Ok(StreamChunk { delta: ChunkDelta::Text { text }, .. }) if text == "最终成功")
    );
}

#[tokio::test]
async fn gives_up_after_max_attempts() {
    let adapter = ScriptAdapter::new(vec![
        Step::Fails(LlmError::new(LlmErrorCode::Network, "断")),
        Step::Fails(LlmError::new(LlmErrorCode::Network, "还断")),
        Step::Fails(LlmError::new(LlmErrorCode::Network, "仍然断")),
    ]);
    let retry = RetryAdapter::new(adapter.clone(), fast());
    let chunks: Vec<_> = retry.stream(&request()).collect().await;
    assert_eq!(adapter.calls(), 3);
    assert_eq!(chunks.len(), 1);
    let error = chunks[0]
        .as_ref()
        .expect_err("最后一次失败要原样交给调用方");
    assert!(
        error.message.contains("已退避重试 2 次"),
        "错误文本要能看出重试跑过: {}",
        error.message
    );
}

#[test]
fn delay_grows_exponentially_and_honours_retry_after() {
    let policy = RetryPolicy {
        jitter_ratio: 0.0,
        ..RetryPolicy::default()
    };
    let plain = LlmError::new(LlmErrorCode::Network, "断");
    assert_eq!(policy.delay(1, &plain), Duration::from_millis(500));
    assert_eq!(policy.delay(2, &plain), Duration::from_secs(1));
    assert_eq!(policy.delay(3, &plain), Duration::from_secs(2));
    assert_eq!(policy.delay(10, &plain), policy.max_delay);

    let mut throttled = LlmError::new(LlmErrorCode::RateLimit, "429");
    throttled.facts = Some(ProviderFacts {
        status: Some(429),
        retry_after_ms: Some(3_000),
        should_retry: None,
    });
    assert_eq!(policy.delay(1, &throttled), Duration::from_secs(3));
}

#[tokio::test]
async fn does_not_wait_when_server_retry_after_exceeds_max_delay() {
    let mut throttled = LlmError::http(LlmErrorCode::RateLimit, 429, "429");
    throttled.facts.as_mut().unwrap().retry_after_ms = Some(60_000);
    let adapter = ScriptAdapter::new(vec![
        Step::Fails(throttled),
        Step::Yields(vec![text_chunk("不该重试")]),
    ]);
    let retry = RetryAdapter::new(adapter.clone(), RetryPolicy::default());
    let chunks: Vec<_> = retry.stream(&request()).collect().await;
    assert_eq!(
        adapter.calls(),
        1,
        "超过 max_delay 的 Retry-After 不应等待重试"
    );
    let error = chunks[0].as_ref().expect_err("交付错误");
    assert!(error.message.contains("Retry-After"), "{}", error.message);
}

#[test]
fn default_policy_retries_ten_times_with_bounded_jitter() {
    let policy = RetryPolicy::default();
    assert_eq!(policy.max_attempts, 11, "首次 + 最多 10 次重试");
    assert_eq!(policy.base_delay, Duration::from_millis(500));
    assert!(policy.jitter_ratio > 0.0);
    let plain = LlmError::new(LlmErrorCode::Network, "断");
    for _ in 0..64 {
        let delay = policy.delay(1, &plain);
        assert!(
            delay >= Duration::from_millis(400) && delay <= Duration::from_millis(600),
            "500ms 基线应带 ±20% 抖动: {delay:?}"
        );
    }
}

#[tokio::test]
async fn stops_retrying_when_total_wait_budget_is_exhausted() {
    let adapter = ScriptAdapter::new(
        (0..20)
            .map(|_| Step::Fails(LlmError::new(LlmErrorCode::Network, "断")))
            .collect(),
    );
    let policy = RetryPolicy {
        max_attempts: 11,
        base_delay: Duration::from_millis(100),
        max_delay: Duration::from_millis(100),
        jitter_ratio: 0.0,
        max_total_delay: Duration::from_millis(350),
    };
    let retry = RetryAdapter::new(adapter.clone(), policy);
    let chunks: Vec<_> = retry.stream(&request()).collect().await;
    assert_eq!(adapter.calls(), 4, "累计等待预算只容纳 3 次退避");
    let error = chunks[0].as_ref().expect_err("预算耗尽后交付错误");
    assert!(
        error.message.contains("重试总时间预算已用尽"),
        "{}",
        error.message
    );
}

#[tokio::test]
async fn cancellation_interrupts_backoff_sleep() {
    let adapter = ScriptAdapter::new(vec![Step::Fails(LlmError::new(
        LlmErrorCode::Network,
        "断",
    ))]);
    let policy = RetryPolicy {
        max_attempts: 11,
        base_delay: Duration::from_secs(10),
        max_delay: Duration::from_secs(10),
        jitter_ratio: 0.0,
        max_total_delay: Duration::from_secs(120),
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let retry = RetryAdapter::new(adapter.clone(), policy);
    let mut stream = retry.stream_with_cancel(&request(), Some(cancel.clone()));
    let task = tokio::spawn(async move { stream.next().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    cancel.store(true, Ordering::Release);
    let item = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("取消应中断退避等待")
        .expect("任务不应 panic");
    assert!(item.is_some());
    assert_eq!(adapter.calls(), 1, "取消后不得再发请求");
}
