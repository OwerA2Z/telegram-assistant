import { Tabs } from "antd";
import { PageHeader } from "../components/PageHeader";
import { AppGeneralTab } from "../components/settings/AppGeneralTab";
import { RateLimitAndQueueTab } from "../components/settings/RateLimitAndQueueTab";
import { WorkerAndPlaybookTab } from "../components/settings/WorkerAndPlaybookTab";
import { LoggingTab } from "../components/settings/LoggingTab";
import { SystemUpdatesTab } from "../components/settings/SystemUpdatesTab";

export function SystemSettings() {
  return (
    <div>
      <PageHeader
        title="系统设置"
        subtitle="集中管理系统名称与时区、Telegram 接口配置、发送限流、运行保护、日志保留与在线更新。"
      />
      <Tabs
        defaultActiveKey="app-general"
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
            key: "system-updates",
            label: "版本与在线更新",
            children: <SystemUpdatesTab />,
          },
        ]}
      />
    </div>
  );
}
