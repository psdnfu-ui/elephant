---
name: git-skill
description: Git workflow automation for elephant project. Use when the user needs to stage, commit, push, or release. Includes bump-version.sh and commit-release.sh integration.
---

# Git Skill — elephant 项目 Git 工作流

## 标准提交流程
```sh
git add -A
git commit -m "<type>: <描述>"
git push origin HEAD
```
type: feat | fix | docs | refactor | test | chore

## 版本发布
```sh
./bump-version.sh patch          # 升级版本号
./commit-release.sh "feat: xxx"  # git add + commit + tag + push
```
bump-version.sh: patch | minor | major

## 项目文件同步
版本号影响以下文件：
- Cargo.toml (root)
- elephant-common/Cargo.toml
- elephant-config/Cargo.toml
- elephant-logger/Cargo.toml
- elephant-context/Cargo.toml
- elephant-storage/Cargo.toml
- elephant-ops/Cargo.toml
- elephant-executor/Cargo.toml
- elephant-cli/src/cli.rs
- version.yaml

## 常用命令
```sh
git status --short
git log --oneline -5
git tag -l 'v*'
cargo check && cargo test   # 提交前验证
```
