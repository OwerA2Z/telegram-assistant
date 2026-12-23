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
        subtitle="统一管理系统时区、Telegram API、发送限流、执行器租期、日志策略与在线更新。"
      />
      <Tabs
        defaultActiveKey="app-general"
        items={[
          {
            key: "app-general",
            label: "基础与 Telegram API",
            children: <AppGeneralTab />,
          },
          {
            key: "rate-limit-queue",
            label: "限流与队列",
            children: <RateLimitAndQueueTab />,
          },
          {
            key: "worker-playbook",
            label: "执行器与剧本引擎",
            children: <WorkerAndPlaybookTab />,
          },
          {
            key: "logging",
            label: "日志策略",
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
