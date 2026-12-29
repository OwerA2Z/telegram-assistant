#!/usr/bin/env bash
set -euo pipefail

# 凡人修仙助手 — 本地轻量发版辅助脚本（兼容 macOS bash 3.2 与 Linux bash）
# 用法：scripts/release.sh [vX.Y.Z] [-m|--message "发布说明"] [--branch main] [--dry-run] [-h|--help]

BRANCH="main"
VERSION=""
MESSAGE=""
DRY_RUN=0

usage() {
  cat <<'EOF'
用法:
  scripts/release.sh [vX.Y.Z] [-m|--message "发布说明"] [--branch <branch>] [--dry-run] [-h|--help]

说明:
  1. 校验当前处于目标发布分支（默认 main）、工作树全量干净，且本地 HEAD 与远端 origin/<branch> 完全一致；
  2. 只读核验本地与远端标签（读取失败立即中止），确保目标版本符合严格三段式 vX.Y.Z、无重名且严格大于当前最新正式版；
  3. --dry-run 模式严格零副作用，仅打印拟执行计划与命令；
  4. 正式模式在人工确认后二次核验本地分支/工作树/HEAD 与远端分支/标签约束未变动，并显式绑定已核验提交创建 Annotated Tag，
     推送时强制禁用 push.followTags 仅推送本次确认的单条标签 ref（绝不使用 --force）。
EOF
}

is_valid_semver() {
  local v="$1"
  LC_ALL=C printf '%s\n' "${v}" | LC_ALL=C grep -Eq '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
}

# 返回 0 表示 $1 > $2，否则返回 1
semver_gt() {
  local a="${1#v}"
  local b="${2#v}"
  local a1 a2 a3 b1 b2 b3
  IFS='.' read -r a1 a2 a3 <<EOF
${a}
EOF
  IFS='.' read -r b1 b2 b3 <<EOF
${b}
EOF
  if [[ "$((10#${a1}))" -gt "$((10#${b1}))" ]]; then
    return 0
  elif [[ "$((10#${a1}))" -lt "$((10#${b1}))" ]]; then
    return 1
  fi
  if [[ "$((10#${a2}))" -gt "$((10#${b2}))" ]]; then
    return 0
  elif [[ "$((10#${a2}))" -lt "$((10#${b2}))" ]]; then
    return 1
  fi
  if [[ "$((10#${a3}))" -gt "$((10#${b3}))" ]]; then
    return 0
  fi
  return 1
}

suggest_next_patch() {
  local latest="$1"
  if [[ -z "${latest}" ]]; then
    printf 'v0.1.0\n'
    return
  fi
  local body="${latest#v}"
  local maj min pat
  IFS='.' read -r maj min pat <<EOF
${body}
EOF
  printf 'v%d.%d.%d\n' "$((10#${maj}))" "$((10#${min}))" "$((10#${pat} + 1))"
}

trim_text() {
  printf '%s' "$1" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//'
}

# 只读查询并核验远端分支 HEAD 与本地/远端全部标签（CR-C03：绝不掩盖远端查询失败）
REMOTE_HEAD=""
ALL_TAGS=""
CURRENT_LATEST=""

fetch_and_verify_remote_state() {
  local expected_head="$1"
  local remote_branch_out=""
  local remote_tags_raw=""
  local local_tags=""
  local remote_tags=""

  if ! remote_branch_out="$(git ls-remote origin "refs/heads/${BRANCH}")"; then
    echo "ERROR: 无法读取远端 origin 分支 refs/heads/${BRANCH}，已中止发版" >&2
    exit 1
  fi
  if [[ -z "${remote_branch_out}" ]]; then
    echo "ERROR: 远端 origin 不存在分支 refs/heads/${BRANCH}" >&2
    exit 1
  fi
  REMOTE_HEAD="$(printf '%s\n' "${remote_branch_out}" | head -n 1 | awk '{print $1}')"
  if [[ -z "${REMOTE_HEAD}" ]]; then
    echo "ERROR: 无法解析远端 origin/${BRANCH} 提交 SHA，已中止发版" >&2
    exit 1
  fi
  if [[ "${expected_head}" != "${REMOTE_HEAD}" ]]; then
    echo "ERROR: 本地 HEAD (${expected_head:0:8}) 与远端 origin/${BRANCH} (${REMOTE_HEAD:0:8}) 不一致，请先同步推送" >&2
    exit 1
  fi

  if ! remote_tags_raw="$(git ls-remote --tags origin)"; then
    echo "ERROR: 无法读取远端 origin 标签列表，为防版本号重复或回退已中止发版" >&2
    exit 1
  fi
  if ! local_tags="$(git tag -l)"; then
    echo "ERROR: 无法读取本地标签列表，已中止发版" >&2
    exit 1
  fi
  if [[ -n "${remote_tags_raw}" ]]; then
    remote_tags="$(printf '%s\n' "${remote_tags_raw}" | awk '{print $2}' | sed -e 's|^refs/tags/||' -e 's|\^{}$||' | sort -u)"
  fi

  ALL_TAGS="$(printf '%s\n%s\n' "${local_tags}" "${remote_tags}" | awk 'NF' | sort -u)"
  CURRENT_LATEST=""
  if [[ -n "${ALL_TAGS}" ]]; then
    local tag_name=""
    while IFS= read -r tag_name; do
      [[ -z "${tag_name}" ]] && continue
      if is_valid_semver "${tag_name}"; then
        if [[ -z "${CURRENT_LATEST}" ]] || semver_gt "${tag_name}" "${CURRENT_LATEST}"; then
          CURRENT_LATEST="${tag_name}"
        fi
      fi
    done <<EOF
${ALL_TAGS}
EOF
  fi
}

verify_target_version_constraints() {
  local target_ver="$1"
  if ! is_valid_semver "${target_ver}"; then
    echo "ERROR: 版本号 '${target_ver}' 不符合严格三段式正式版规范（vX.Y.Z，禁止预发布后缀与前导零）" >&2
    exit 1
  fi
  if [[ -n "${ALL_TAGS}" ]]; then
    if printf '%s\n' "${ALL_TAGS}" | grep -Fxq -- "${target_ver}"; then
      echo "ERROR: 标签 '${target_ver}' 已存在于本地或远端，禁止覆盖重名标签" >&2
      exit 1
    fi
  fi
  if [[ -n "${CURRENT_LATEST}" ]]; then
    if ! semver_gt "${target_ver}" "${CURRENT_LATEST}"; then
      echo "ERROR: 目标版本 '${target_ver}' 必须严格大于当前最新正式版 '${CURRENT_LATEST}'" >&2
      exit 1
    fi
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      usage
      exit 0
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --branch)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: --branch 缺少分支名参数" >&2
        exit 2
      fi
      BRANCH="$2"
      shift 2
      ;;
    --branch=*)
      BRANCH="${1#--branch=}"
      shift
      ;;
    -m|--message)
      if [[ $# -lt 2 ]]; then
        echo "ERROR: $1 缺少发布说明参数" >&2
        exit 2
      fi
      MESSAGE="$2"
      shift 2
      ;;
    --message=*)
      MESSAGE="${1#--message=}"
      shift
      ;;
    -*)
      echo "ERROR: 未知参数: $1" >&2
      usage >&2
      exit 2
      ;;
    *)
      if [[ -n "${VERSION}" ]]; then
        echo "ERROR: 重复指定版本号参数: $1" >&2
        exit 2
      fi
      VERSION="$1"
      shift
      ;;
  esac
done

if ! git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  echo "ERROR: 当前目录不在 Git 仓库中" >&2
  exit 1
fi

CURRENT_BRANCH="$(git symbolic-ref --short -q HEAD || true)"
if [[ -z "${CURRENT_BRANCH}" ]]; then
  echo "ERROR: 当前处于 detached HEAD 状态，请先切换到发布分支 '${BRANCH}'" >&2
  exit 1
fi
if [[ "${CURRENT_BRANCH}" != "${BRANCH}" ]]; then
  echo "ERROR: 当前分支为 '${CURRENT_BRANCH}'，与目标发布分支 '${BRANCH}' 不一致" >&2
  exit 1
fi

DIRTY_OUTPUT="$(git status --porcelain --untracked-files=all)"
if [[ -n "${DIRTY_OUTPUT}" ]]; then
  echo "ERROR: 工作树存在未提交改动或未跟踪文件，已拒绝发版：" >&2
  printf '%s\n' "${DIRTY_OUTPUT}" >&2
  exit 1
fi

VERIFIED_HEAD="$(git rev-parse --verify HEAD^{commit})"

# 首次只读核验远端分支与全部标签
fetch_and_verify_remote_state "${VERIFIED_HEAD}"

SUGGESTED_NEXT="$(suggest_next_patch "${CURRENT_LATEST}")"

if [[ -z "${VERSION}" ]]; then
  printf '当前最新正式版：%s\n' "${CURRENT_LATEST:-（无）}"
  printf '请输入目标正式版标签 [默认 %s]: ' "${SUGGESTED_NEXT}"
  IFS= read -r INPUT_VERSION || true
  INPUT_VERSION="$(trim_text "${INPUT_VERSION}")"
  if [[ -z "${INPUT_VERSION}" ]]; then
    VERSION="${SUGGESTED_NEXT}"
  else
    VERSION="${INPUT_VERSION}"
  fi
fi

verify_target_version_constraints "${VERSION}"

if [[ -z "$(trim_text "${MESSAGE}")" ]]; then
  printf '请输入 %s 的发布说明（单行，不能为空）: ' "${VERSION}"
  IFS= read -r INPUT_MSG || true
  MESSAGE="${INPUT_MSG}"
fi

if [[ -z "$(trim_text "${MESSAGE}")" ]]; then
  echo "ERROR: 发布说明不能为空" >&2
  exit 1
fi

echo "────────────────────────────────────────"
echo "发版计划确认："
echo "  发布分支:     ${BRANCH}"
echo "  绑定提交:     ${VERIFIED_HEAD}"
echo "  当前最新版本: ${CURRENT_LATEST:-（尚无正式版标签）}"
echo "  目标版本标签: ${VERSION}"
echo "  发布说明:     ${MESSAGE}"
echo "  拟执行命令:"
echo "    git tag -a \"${VERSION}\" -m \"<release-message>\" \"${VERIFIED_HEAD}\""
echo "    git -c push.followTags=false push --no-follow-tags origin \"refs/tags/${VERSION}\""
echo "────────────────────────────────────────"

if [[ "${DRY_RUN}" -eq 1 ]]; then
  echo "[dry-run] 预演完成，未创建标签，也未推送远端。"
  exit 0
fi

printf '确认创建 Annotated Tag %s 并推送到 origin？[y/N]: ' "${VERSION}"
IFS= read -r CONFIRM || true
CONFIRM_LOWER="$(printf '%s' "${CONFIRM}" | tr '[:upper:]' '[:lower:]')"
if [[ "${CONFIRM_LOWER}" != "y" && "${CONFIRM_LOWER}" != "yes" ]]; then
  echo "已取消发版。" >&2
  exit 1
fi

# 二次核验：防止人工确认期间本地分支/工作树/HEAD 或远端分支/标签状态发生变化
CURRENT_BRANCH_AFTER="$(git symbolic-ref --short -q HEAD || true)"
if [[ "${CURRENT_BRANCH_AFTER}" != "${BRANCH}" ]]; then
  echo "ERROR: 确认期间当前分支已变更为 '${CURRENT_BRANCH_AFTER:-detached}'，已中止打标" >&2
  exit 1
fi

DIRTY_AFTER="$(git status --porcelain --untracked-files=all)"
if [[ -n "${DIRTY_AFTER}" ]]; then
  echo "ERROR: 确认期间工作树出现未提交改动，已中止打标" >&2
  exit 1
fi

HEAD_AFTER="$(git rev-parse --verify HEAD^{commit})"
if [[ "${HEAD_AFTER}" != "${VERIFIED_HEAD}" ]]; then
  echo "ERROR: 确认期间本地 HEAD 已从 ${VERIFIED_HEAD:0:8} 变更为 ${HEAD_AFTER:0:8}，已中止打标" >&2
  exit 1
fi

fetch_and_verify_remote_state "${VERIFIED_HEAD}"
verify_target_version_constraints "${VERSION}"

git tag -a "${VERSION}" -m "${MESSAGE}" "${VERIFIED_HEAD}"
git -c push.followTags=false push --no-follow-tags origin "refs/tags/${VERSION}"

echo "发版成功：已推送正式版标签 ${VERSION} (${VERIFIED_HEAD:0:8}) 到 origin。"
