import { Tabs } from "antd";
import { useSearchParams } from "react-router-dom";
import { PageHeader } from "../components/PageHeader";
import { AppGeneralTab } from "../components/settings/AppGeneralTab";
import { RateLimitAndQueueTab } from "../components/settings/RateLimitAndQueueTab";
import { WorkerAndPlaybookTab } from "../components/settings/WorkerAndPlaybookTab";
import { LoggingTab } from "../components/settings/LoggingTab";
import { AiDiagnosisTab } from "../components/settings/AiDiagnosisTab";
import { SystemUpdatesTab } from "../components/settings/SystemUpdatesTab";

const VALID_TAB_KEYS = new Set([
  "app-general",
  "rate-limit-queue",
  "worker-playbook",
  "logging",
  "ai-diagnosis",
  "system-updates",
]);

export function SystemSettings() {
  const [searchParams, setSearchParams] = useSearchParams();
  const rawTab = searchParams.get("tab") || "";
  const activeKey = VALID_TAB_KEYS.has(rawTab) ? rawTab : "app-general";

  const handleTabChange = (key: string) => {
    const next = new URLSearchParams(searchParams);
    next.set("tab", key);
    setSearchParams(next, { replace: true });
  };

  return (
    <div>
      <PageHeader
        title="系统设置"
        subtitle="集中管理系统名称与时区、Telegram 接口配置、发送限流、运行保护、日志保留、AI 诊断接入与在线更新。"
      />
      <Tabs
        activeKey={activeKey}
        onChange={handleTabChange}
        items={[
          {
            key: "app-general",
            label: "基础与 Telegram 接入",
            children: <AppGeneralTab />,
          },
          {
            key: "rate-limit-queue",
            label: "发送限流与排队",
            children: <RateLimitAndQueueTab />,
          },
          {
            key: "worker-playbook",
            label: "运行保护与剧本引擎",
            children: <WorkerAndPlaybookTab />,
          },
          {
            key: "logging",
            label: "运行日志设置",
            children: <LoggingTab />,
          },
          {
            key: "ai-diagnosis",
            label: "AI 诊断接入",
            children: <AiDiagnosisTab />,
          },
          {
            key: "system-updates",
            label: "版本与在线更新",
            children: <SystemUpdatesTab />,
          },
        ]}
      />
    </div>
  );
}
