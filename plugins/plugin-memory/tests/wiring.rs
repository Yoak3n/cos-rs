//! M1 验收：plugin-memory 接线（服务提供 + 四工具注册 + 经注册表执行诚实出口）。

use std::sync::Arc;

use cos_core::{Context, Plugin};
use cos_llm::LlmRegistry;
use cos_loader::ConfigBaseDir;
use cos_memory::MemoryStore;
use cos_test_support::MockAdapter;
use cos_tools::{ToolRegistry, ToolRun};
use plugin_memory::{MemoryConfig, MemoryPlugin};
use serde_json::json;

/// 测试用临时库路径。
fn temp_db() -> String {
    std::env::temp_dir()
        .join(format!("plugin-memory-wiring-{}.db", std::process::id()))
        .to_string_lossy()
        .into_owned()
}

#[tokio::test]
async fn apply_wires_memory_service_and_four_tools() {
    let path = temp_db();
    let ctx = Context::root();
    // LLM 统一管理：宿主装配注册表 + 注册 "default"（空脚本 mock）
    ctx.provide(LlmRegistry::new(&ctx)).unwrap();
    ctx.get::<LlmRegistry>()
        .unwrap()
        .register("default", Arc::new(MockAdapter::new("memory-mock", vec![])))
        .unwrap();
    ctx.provide(ToolRegistry::new(&ctx)).unwrap();

    MemoryPlugin
        .apply(
            &ctx,
            &MemoryConfig {
                db_path: path.clone(),
                llm: None,
                max_context_chars: 6000,
                keep_tail: 6,
                digest_every: 8,
            },
        )
        .unwrap();

    // 服务就绪
    assert!(ctx.get::<MemoryStore>().is_ok(), "memory 服务应被提供");

    // 四工具注册
    let registry = ctx.get::<ToolRegistry>().unwrap();
    let names: Vec<String> = registry
        .list()
        .into_iter()
        .map(|tool| tool.name().to_string())
        .collect();
    for expected in ["recall", "remember", "inventory", "demote"] {
        assert!(
            names.iter().any(|name| name == expected),
            "缺少工具 {expected}（现有: {names:?}）"
        );
    }

    // 经注册表执行 recall：空库 → 诚实出口
    let run = ToolRun {
        call_id: "c1".into(),
        name: "recall".into(),
        arguments: json!({ "query": "吉他" }),
        turn: 1,
        step: 1,
        caller: Default::default(),
    };
    let outcome = registry.execute(&ctx, &run).await;
    assert!(!outcome.is_error);
    assert!(
        outcome.content.contains("无相关记忆"),
        "空库 recall 应诚实出口，实际: {}",
        outcome.content
    );

    drop(ctx);
    let _ = std::fs::remove_file(&path);
}

#[tokio::test]
async fn relative_db_path_is_resolved_against_config_base_dir() {
    let base = std::env::temp_dir().join(format!("plugin-memory-base-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let ctx = Context::root();
    ctx.provide(ConfigBaseDir::new(&base)).unwrap();
    ctx.provide(LlmRegistry::new(&ctx)).unwrap();
    ctx.get::<LlmRegistry>()
        .unwrap()
        .register("default", Arc::new(MockAdapter::new("memory-mock", vec![])))
        .unwrap();
    ctx.provide(ToolRegistry::new(&ctx)).unwrap();

    MemoryPlugin
        .apply(
            &ctx,
            &MemoryConfig {
                db_path: "nested/memory.db".into(),
                llm: None,
                max_context_chars: 6000,
                keep_tail: 6,
                digest_every: 8,
            },
        )
        .unwrap();

    assert!(
        base.join("nested/memory.db").exists(),
        "相对 db_path 应落在配置基准目录: {}",
        base.display()
    );
    drop(ctx);
    let _ = std::fs::remove_dir_all(&base);
}
