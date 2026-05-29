#!/usr/bin/env bash
# bump-version.sh — 自动版本号升级
# 用法:
#   ./bump-version.sh patch    # bug修复:  0.10.1 → 0.10.2
#   ./bump-version.sh minor    # 功能优化: 0.10.2 → 0.10.3
#   ./bump-version.sh major    # 架构变更: 0.10.x → 0.11.0
#
# 自动同步 version.yaml → 7 Cargo.toml → .deepseek/instructions.md → 4 docs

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

# 更新 version.yaml
if [[ "$OSTYPE" == "darwin"* ]]; then
    sed -i '' "s/version: \"${OLD}\"/version: \"${NEW}\"/" "$VFILE"
    sed -i '' "s/major: [0-9]*/major: ${MAJOR}/" "$VFILE"
    sed -i '' "s/minor: [0-9]*/minor: ${MINOR}/" "$VFILE"
    sed -i '' "s/patch: [0-9]*/patch: ${PATCH}/" "$VFILE"
    sed -i '' "s/last_release: \".*\"/last_release: \"$(date +%Y-%m-%d)\"/" "$VFILE"
else
    sed -i "s/version: \"${OLD}\"/version: \"${NEW}\"/" "$VFILE"
    sed -i "s/major: [0-9]*/major: ${MAJOR}/" "$VFILE"
    sed -i "s/minor: [0-9]*/minor: ${MINOR}/" "$VFILE"
    sed -i "s/patch: [0-9]*/patch: ${PATCH}/" "$VFILE"
    sed -i "s/last_release: \".*\"/last_release: \"$(date +%Y-%m-%d)\"/" "$VFILE"
fi

# 同步 elephant-cli/src/cli.rs (clap version 属性)
if [[ -f "elephant-cli/src/cli.rs" ]]; then
    if [[ "$OSTYPE" == "darwin"* ]]; then
        sed -i '' "s/version = \"${OLD}\"/version = \"${NEW}\"/" elephant-cli/src/cli.rs
    else
        sed -i "s/version = \"${OLD}\"/version = \"${NEW}\"/" elephant-cli/src/cli.rs
    fi
    echo "  ✓ elephant-cli/src/cli.rs"
fi

# 同步 Cargo.toml (9个 workspace member)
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
        if [[ "$OSTYPE" == "darwin"* ]]; then
            sed -i '' "s/version = \"${OLD}\"/version = \"${NEW}\"/" "$cargo"
        else
            sed -i "s/version = \"${OLD}\"/version = \"${NEW}\"/" "$cargo"
        fi
        echo "  ✓ $cargo"
    fi
done

# 同步 .deepseek/instructions.md
if [[ -f ".deepseek/instructions.md" ]]; then
    if [[ "$OSTYPE" == "darwin"* ]]; then
        sed -i '' "s/v${OLD}/v${NEW}/g" .deepseek/instructions.md
    else
        sed -i "s/v${OLD}/v${NEW}/g" .deepseek/instructions.md
    fi
    echo "  ✓ .deepseek/instructions.md"
fi

# 同步文档 (README, ARCHITECTURE, AUDIT, YAML_REFERENCE)
for doc in README.md ARCHITECTURE.md AUDIT.md YAML_REFERENCE.md; do
    if [[ -f "$doc" ]]; then
        if [[ "$OSTYPE" == "darwin"* ]]; then
            sed -i '' "s/v${OLD}/v${NEW}/g" "$doc"
        else
            sed -i "s/v${OLD}/v${NEW}/g" "$doc"
        fi
        echo "  ✓ $doc"
    fi
done

echo ""
echo "✅ 版本同步完成: v${OLD} → v${NEW}"
echo "   同步文件数: 9 Cargo.toml + 1 cli.rs + 1 config + 4 docs = 15"
echo ""
echo "📋 下一步:"
echo "   ./commit-release.sh \"v${NEW}: <功能描述>\""
