#!/usr/bin/env bash
# bump-version.sh — 自动版本号升级
# 用法:
#   ./bump-version.sh patch    # bug修复:  0.10.1 → 0.10.2
#   ./bump-version.sh minor    # 功能优化: 0.10.2 → 0.10.3
#   ./bump-version.sh major    # 架构变更: 0.10.x → 0.11.0
#
# 自动同步 version.yaml → Cargo.toml → .codewhale/ → AGENTS.md → docs

set -euo pipefail
cd "$(dirname "$0")"

LEVEL="${1:-patch}"
VFILE="version.yaml"

# 读取当前版本
OLD=$(grep '^version:' "$VFILE" | head -1 | sed 's/.*"\(.*\)".*/\1/')
MAJOR=$(echo "$OLD" | cut -d. -f1)
MINOR=$(echo "$OLD" | cut -d. -f2)
PATCH=$(echo "$OLD" | cut -d. -f3)

# 计算新版本
case "$LEVEL" in
    patch)  PATCH=$((PATCH + 1)) ;;
    minor)  MINOR=$((MINOR + 1)); PATCH=0 ;;
    major)  MAJOR=$((MAJOR + 1)); MINOR=0; PATCH=0 ;;
    *)      echo "用法: $0 {patch|minor|major}"; exit 1 ;;
esac

NEW="${MAJOR}.${MINOR}.${PATCH}"

echo "🚀 版本升级: v${OLD} → v${NEW} (${LEVEL})"

sed_inplace() {
    if [[ "$OSTYPE" == "darwin"* ]]; then
        sed -i '' "$@"
    else
        sed -i "$@"
    fi
}

# 更新 version.yaml
sed_inplace "s/version: \"${OLD}\"/version: \"${NEW}\"/" "$VFILE"
sed_inplace "s/major: [0-9]*/major: ${MAJOR}/" "$VFILE"
sed_inplace "s/minor: [0-9]*/minor: ${MINOR}/" "$VFILE"
sed_inplace "s/patch: [0-9]*/patch: ${PATCH}/" "$VFILE"
sed_inplace "s/last_release: \".*\"/last_release: \"$(date +%Y-%m-%d)\"/" "$VFILE"

# 同步 elephant-cli/src/cli.rs (clap version 属性)
if [[ -f "elephant-cli/src/cli.rs" ]]; then
    sed_inplace "s/version = \"${OLD}\"/version = \"${NEW}\"/" elephant-cli/src/cli.rs
    echo "  ✓ elephant-cli/src/cli.rs"
fi

# 同步 Cargo.toml (9 个 workspace member)
for cargo in Cargo.toml \
             elephant-cli/Cargo.toml \
             elephant-common/Cargo.toml \
             elephant-config/Cargo.toml \
             elephant-context/Cargo.toml \
             elephant-executor/Cargo.toml \
             elephant-logger/Cargo.toml \
             elephant-ops/Cargo.toml \
             elephant-storage/Cargo.toml; do
    if [[ -f "$cargo" ]]; then
        sed_inplace "s/version = \"${OLD}\"/version = \"${NEW}\"/" "$cargo"
        echo "  ✓ $cargo"
    fi
done

# 同步 .codewhale/ 文档（vX.Y.Z 格式）
for doc in .codewhale/instructions.md \
           .codewhale/workflow.md \
           .codewhale/restrictions.md; do
    if [[ -f "$doc" ]]; then
        sed_inplace "s/v${OLD}/v${NEW}/g" "$doc"
        echo "  ✓ $doc"
    fi
done

# 同步 .codewhale/agents/*.yaml（version 字段 + 文中版本号）
for agent in .codewhale/agents/dm.yaml \
             .codewhale/agents/developer.yaml \
             .codewhale/agents/tester.yaml \
             .codewhale/agents/reviewer.yaml; do
    if [[ -f "$agent" ]]; then
        sed_inplace "s/version: \"${OLD}\"/version: \"${NEW}\"/" "$agent"
        sed_inplace "s/v${OLD}/v${NEW}/g" "$agent"
        echo "  ✓ $agent"
    fi
done

# 同步 Cursor 配置
if [[ -f "AGENTS.md" ]]; then
    sed_inplace "s/v${OLD}/v${NEW}/g" AGENTS.md
    echo "  ✓ AGENTS.md"
fi
for rule in .cursor/rules/elephant-architecture.mdc \
            .cursor/rules/elephant-operators.mdc \
            .cursor/rules/elephant-pipeline-yaml.mdc \
            .cursor/rules/elephant-dev-workflow.mdc; do
    if [[ -f "$rule" ]]; then
        sed_inplace "s/v${OLD}/v${NEW}/g" "$rule"
        echo "  ✓ $rule"
    fi
done

# 兼容：同步 .deepseek/instructions.md（若本地存在）
if [[ -f ".deepseek/instructions.md" ]]; then
    sed_inplace "s/v${OLD}/v${NEW}/g" .deepseek/instructions.md
    echo "  ✓ .deepseek/instructions.md"
fi

# 同步文档 (README, ARCHITECTURE, AUDIT, YAML_REFERENCE)
for doc in README.md ARCHITECTURE.md AUDIT.md YAML_REFERENCE.md; do
    if [[ -f "$doc" ]]; then
        sed_inplace "s/v${OLD}/v${NEW}/g" "$doc"
        echo "  ✓ $doc"
    fi
done

echo ""
echo "✅ 版本同步完成: v${OLD} → v${NEW}"
echo ""
echo "📋 下一步:"
echo "   ./commit-release.sh \"v${NEW}: <功能描述>\""
