import React from "react";
import ReactDOM, { createRoot, type Root } from "react-dom/client";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ConfigProvider, unstableSetRender } from "antd";
import zhCN from "antd/locale/zh_CN";
import "./styles/global.css";
import { APP_THEME, App } from "./App";

type AntdRenderContainer = (Element | DocumentFragment) & {
  _reactRoot?: Root;
};

// 兼容 React 19：接管 Ant Design v5 静态方法（message / notification / Modal.confirm 等）的挂载与异步卸载
unstableSetRender((node, container) => {
  const target = container as AntdRenderContainer;
  target._reactRoot ||= createRoot(target);
  const root = target._reactRoot;
  root.render(node);

  return async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
    if (target._reactRoot === root) {
      delete target._reactRoot;
    }
    root.unmount();
  };
});

// 让静态提示与确认弹窗继承应用主题和中文语言包，同时消除开发态上下文缺失警告
ConfigProvider.config({
  holderRender: (children) => (
    <ConfigProvider locale={zhCN} theme={APP_THEME}>
      {children}
    </ConfigProvider>
  ),
});

const queryClient = new QueryClient({
  defaultOptions: {
    queries: { retry: 1, refetchOnWindowFocus: false },
  },
});

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <QueryClientProvider client={queryClient}>
      <App />
    </QueryClientProvider>
  </React.StrictMode>
);
