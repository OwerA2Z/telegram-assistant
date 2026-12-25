import React from "react";
import { Button, Result, Space } from "antd";

export interface ErrorBoundaryProps {
  children: React.ReactNode;
  resetKey?: string;
  scope?: "app" | "route";
  onBackHome?: () => void;
}

interface ErrorBoundaryState {
  hasError: boolean;
  error: Error | null;
}

function isChunkLoadError(error: Error | null): boolean {
  if (!error) return false;
  if (error.name === "ChunkLoadError") return true;
  const message = error.message || "";
  return /ChunkLoadError|Failed to fetch dynamically imported module|Importing a module script failed|error loading dynamically imported module/i.test(
    message
  );
}

export class ErrorBoundary extends React.Component<
  ErrorBoundaryProps,
  ErrorBoundaryState
> {
  constructor(props: ErrorBoundaryProps) {
    super(props);
    this.state = { hasError: false, error: null };
  }

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { hasError: true, error };
  }

  componentDidCatch(error: Error, errorInfo: React.ErrorInfo): void {
    console.error("[ErrorBoundary]", {
      scope: this.props.scope ?? "route",
      name: error.name,
      message: error.message,
      stack: error.stack,
      componentStack: errorInfo.componentStack,
    });
  }

  componentDidUpdate(prevProps: ErrorBoundaryProps): void {
    if (this.state.hasError && prevProps.resetKey !== this.props.resetKey) {
      this.setState({ hasError: false, error: null });
    }
  }

  private handleRetry = (): void => {
    this.setState({ hasError: false, error: null });
  };

  private handleReload = (): void => {
    window.location.reload();
  };

  private handleBackHome = (): void => {
    this.setState({ hasError: false, error: null });
    if (this.props.onBackHome) {
      this.props.onBackHome();
      return;
    }
    window.location.assign("/dashboard");
  };

  render(): React.ReactNode {
    if (!this.state.hasError) {
      return this.props.children;
    }

    const chunkError = isChunkLoadError(this.state.error);
    const isAppScope = this.props.scope === "app";

    return (
      <div
        role="alert"
        data-testid={`error-boundary-${this.props.scope ?? "route"}`}
        style={{
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          width: "100%",
          minHeight: isAppScope ? "100vh" : 360,
          padding: isAppScope ? "24px 16px" : "32px 16px",
          background: isAppScope ? "#f5f7fa" : "transparent",
        }}
      >
        <Result
          status="error"
          title={chunkError ? "页面资源已更新或加载失败" : "页面渲染遇到异常"}
          subTitle={
            chunkError
              ? "页面资源已更新或加载失败，请刷新页面获取最新版本。"
              : "页面渲染遇到异常，请重试或返回首页。"
          }
          extra={
            <Space wrap>
              {chunkError ? (
                <>
                  <Button type="primary" onClick={this.handleReload}>
                    刷新页面
                  </Button>
                  <Button onClick={this.handleRetry}>重试</Button>
                  <Button onClick={this.handleBackHome}>返回首页</Button>
                </>
              ) : (
                <>
                  <Button type="primary" onClick={this.handleRetry}>
                    重试
                  </Button>
                  <Button onClick={this.handleReload}>刷新页面</Button>
                  <Button onClick={this.handleBackHome}>返回首页</Button>
                </>
              )}
            </Space>
          }
        />
      </div>
    );
  }
}
