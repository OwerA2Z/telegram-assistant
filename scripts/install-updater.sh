#!/usr/bin/env bash
set -euo pipefail

# 宿主机受限更新器一次性安装脚本（仅用于 Linux systemd 服务器）
# 使用前请先核验 .env 中 SYSTEM_UPDATE_ALLOWED_USERS 白名单管理员归属与密码，并确认以生产配置解除源码挂载。

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BRANCH="${1:-main}"
SERVICE_NAME="telegram-updater.service"
TEMPLATE="${REPO_DIR}/scripts/telegram-updater.service.template"
TARGET_UNIT="/etc/systemd/system/${SERVICE_NAME}"

if [[ ! -f "${REPO_DIR}/.env" ]]; then
  echo "ERROR: 未找到 ${REPO_DIR}/.env。" >&2
  echo "提示：应用本身默认支持无 .env 开箱启动，仅主动启用宿主机在线更新器时需要在项目根目录创建最小 .env" >&2
  echo "（至少包含 SYSTEM_UPDATE_ENABLED=true 与 24 位以上随机 SYSTEM_UPDATE_TOKEN；请勿将该文件放入 ./.updater/ 目录）。" >&2
  exit 1
fi

if ! grep -Eq '^SYSTEM_UPDATE_TOKEN=.{24,}' "${REPO_DIR}/.env"; then
  echo "ERROR: .env 中 SYSTEM_UPDATE_TOKEN 未设置或长度不足 24 位" >&2
  exit 1
fi

mkdir -p "${REPO_DIR}/.updater"
chmod 0750 "${REPO_DIR}/.updater"

sed \
  -e "s|__REPO_DIR__|${REPO_DIR}|g" \
  -e "s|__BRANCH__|${BRANCH}|g" \
  "${TEMPLATE}" > "${TARGET_UNIT}"

chmod 0644 "${TARGET_UNIT}"
systemctl daemon-reload
systemctl enable --now "${SERVICE_NAME}"
systemctl status "${SERVICE_NAME}" --no-pager

CHANNEL_DISPLAY="tag"
ENV_CHANNEL_LINE="$(grep -E '^SYSTEM_UPDATE_CHANNEL=' "${REPO_DIR}/.env" | tail -n 1 || true)"
if [[ -n "${ENV_CHANNEL_LINE}" ]]; then
  RAW_CHANNEL="${ENV_CHANNEL_LINE#SYSTEM_UPDATE_CHANNEL=}"
  RAW_CHANNEL="${RAW_CHANNEL%\"}"
  RAW_CHANNEL="${RAW_CHANNEL#\"}"
  RAW_CHANNEL="${RAW_CHANNEL%\'}"
  RAW_CHANNEL="${RAW_CHANNEL#\'}"
  RAW_CHANNEL="$(printf '%s' "${RAW_CHANNEL}" | tr '[:upper:]' '[:lower:]' | tr -d '[:space:]')"
  if [[ -n "${RAW_CHANNEL}" ]]; then
    CHANNEL_DISPLAY="${RAW_CHANNEL}"
  fi
fi

echo ""
echo "安装完成！当前更新通道（来自 .env SYSTEM_UPDATE_CHANNEL，默认 tag）：${CHANNEL_DISPLAY}，受信任分支：${BRANCH}"
echo "1. 首次安装或解除旧源码挂载时，请使用生产配置重建容器："
echo "   cd ${REPO_DIR} && docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --build"
echo "2. 若从旧版在线更新升级后首次切换到双通道版本，请在宿主机重启更新器服务："
echo "   sudo systemctl restart ${SERVICE_NAME}"
echo "3. 若后续修改 .env 中的 SYSTEM_UPDATE_CHANNEL，须同时重启更新器并重建 app 容器（docker compose restart 不会更新容器环境变量）："
echo "   sudo systemctl restart ${SERVICE_NAME}"
echo "   cd ${REPO_DIR} && docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --no-deps --no-build app"
