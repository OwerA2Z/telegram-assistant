import type { ReactNode } from "react";
import { Space, Typography } from "antd";

interface PageHeaderProps {
  title: string;
  subtitle?: ReactNode;
  tags?: ReactNode;
  extra?: ReactNode;
}

export function PageHeader({ title, subtitle, tags, extra }: PageHeaderProps) {
  return (
    <div className="app-page-header">
      <div className="app-page-header-left">
        <div className="app-page-header-title-row">
          <Typography.Title level={4} style={{ margin: 0, color: "#0f172a", fontWeight: 600 }}>
            {title}
          </Typography.Title>
          {tags}
        </div>
        {subtitle && <div className="app-page-header-subtitle">{subtitle}</div>}
      </div>
      {extra && (
        <Space wrap size={8}>
          {extra}
        </Space>
      )}
    </div>
  );
}
