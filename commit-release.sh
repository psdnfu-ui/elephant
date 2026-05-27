#!/usr/bin/env bash
# commit-release.sh — 自动 Git 提交 + 打标签
# 用法:
#   ./commit-release.sh "feat: 新增存储插件架构 v0.10.1"
#   ./commit-release.sh "fix: 修复 group_by 结果错误 v0.10.1"
#
# 自动读取 version.yaml 获取版本号，生成 tag 并推送。

set -euo pipefail
cd "$(dirname "$0")"

VFILE="version.yaml"
MSG="${1:-}"

if [[ -z "$MSG" ]]; then
    echo "用法: $0 \"<type>: <描述>\""
    echo "  type: feat | fix | docs | refactor | test | chore"
    exit 1
fi

# 读取版本号
VERSION=$(grep '^version:' "$VFILE" | head -1 | sed 's/.*"\(.*\)".*/\1/')
TAG="v${VERSION}"
DATE=$(date +%Y-%m-%d)

echo "📦 准备发布: ${TAG}"
echo "   提交信息: ${MSG}"
echo ""

# 确保工作区干净（可选检查）
if [[ -n "$(git status --porcelain)" ]]; then
    echo "⚠️  工作区有未提交的更改："
    git status --short
    echo ""
fi

# Git add + commit
echo "📝 git add -A"
git add -A

echo "📝 git commit"
git commit -m "${MSG}" || echo "  (无可提交内容)"

# 打标签
echo ""
echo "🏷️  git tag ${TAG}"
if git tag -l "$TAG" | grep -q "$TAG"; then
    echo "  ⚠️  标签 ${TAG} 已存在，跳过"
else
    git tag -a "$TAG" -m "Release ${TAG} — ${DATE}" || {
        echo "  ⚠️  标签创建失败，可能已存在"
    }
fi

# 推送
echo ""
echo "📤 推送分支 + 标签到远程..."
git push origin HEAD 2>/dev/null || echo "  ⚠️  推送分支失败"
git push origin "$TAG" 2>/dev/null || echo "  ⚠️  推送标签失败"

echo ""
echo "✅ 发布完成: ${TAG}"
echo "   提交: ${MSG}"
echo "   标签: ${TAG}"
