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

## 版本发布（推荐）
```sh
./bump-version.sh patch          # 升级版本号 (12文件同步)
./commit-release.sh "feat: xxx"  # git add + commit + tag + push
```
bump-version.sh 支持: patch (bug修复) | minor (架构变更) | major (大版本)
commit-release.sh 自动读取 version.yaml，创建 tag vX.Y.Z 并推送

## 查看状态
```sh
git status --short
git log --oneline -5
git tag -l 'v*'
```
