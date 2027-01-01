//! Drop-free process exit must not leave resolvable scene evidence.
use base64::{Engine, engine::general_purpose::STANDARD};
use cos_agent_loop::scene::{FileStore, Grant, SceneTask};
use cos_llm::{InputContent, LlmAdapter, LlmRequest, LlmStream};
use std::{process::Command, sync::Arc, time::Instant};

struct NeverSend;
impl LlmAdapter for NeverSend {
    fn id(&self) -> &str {
        "offline"
    }
    fn direct_scene_target(&self) -> bool {
        true
    }
    fn input_content(&self) -> &[InputContent] {
        &[InputContent::Image]
    }
    fn stream(&self, _: &LlmRequest) -> LlmStream {
        panic!("no requests in recovery test")
    }
}

#[test]
fn orphan_after_process_exit() {
    const CHILD: &str = "COS_TEST_SCENE_PRIVATE_CHILD_DIR";
    if let Some(dir) = std::env::var_os(CHILD) {
        let store = FileStore::open(std::path::Path::new(&dir)).unwrap();
        let _active = SceneTask::approved_in(
            "test",
            "test",
            vec![STANDARD.encode(include_bytes!("fixtures/scene-a.jpg"))],
            Arc::new(NeverSend),
            Grant::default(),
            Instant::now(),
            Some(&store),
        )
        .unwrap();
        // Simulate abrupt termination of this test child alone, without unwinding.
        std::process::exit(73);
    }
    let root = tempfile::tempdir().unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "orphan_after_process_exit"])
        .env(CHILD, root.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(73));
    let count = || {
        std::fs::read_dir(root.path().join("attachments/scene"))
            .unwrap()
            .flatten()
            .filter(|e| e.file_type().unwrap().is_dir())
            .map(|e| std::fs::read_dir(e.path()).unwrap().count())
            .sum::<usize>()
    };
    assert_eq!(count(), 1);
    let _store = FileStore::open(root.path()).unwrap();
    assert_eq!(count(), 0);
}
