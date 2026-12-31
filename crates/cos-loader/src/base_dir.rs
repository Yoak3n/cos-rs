//! 宿主提供的配置路径基准：插件配置中的相对路径（如 `plugin-memory` 的 `db_path`）
//! 可经 [`ConfigBaseDir::resolve`] 以此目录为锚点解析；未提供该服务时插件回退到进程 cwd。

use std::path::{Path, PathBuf};

use cos_core::Service;

/// 插件配置相对路径的基准目录。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigBaseDir {
    path: PathBuf,
}

impl ConfigBaseDir {
    /// 以 `path` 作为相对路径基准（不访问文件系统；宿主通常传入已绝对化的数据目录）。
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// 基准目录本身。
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 解析路径：绝对路径原样返回，相对路径拼接基准目录。
    pub fn resolve(&self, path: impl AsRef<Path>) -> PathBuf {
        let path = path.as_ref();
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            self.path.join(path)
        }
    }
}

impl Service for ConfigBaseDir {
    const NAME: &'static str = "config-base-dir";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_joins_relative_and_preserves_absolute() {
        let base = ConfigBaseDir::new("/data/app");
        assert_eq!(
            base.resolve("memory.db"),
            PathBuf::from("/data/app/memory.db")
        );
        assert_eq!(
            base.resolve("/tmp/other.db"),
            PathBuf::from("/tmp/other.db")
        );
    }
}
