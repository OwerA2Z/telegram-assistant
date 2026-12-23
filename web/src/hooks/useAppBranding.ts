import { useEffect } from "react";
import { useQuery } from "@tanstack/react-query";
import { fetchPublicSystemSettings } from "../api/systemSettings";

const DEFAULT_APP_NAME = "凡人修仙助手";

export function useAppBranding() {
  const { data } = useQuery({
    queryKey: ["system-settings", "public"],
    queryFn: fetchPublicSystemSettings,
    staleTime: 60_000,
    retry: 1,
  });

  const appName = (data?.app_name || "").trim() || DEFAULT_APP_NAME;
  const shortName = appName.slice(0, 2);

  useEffect(() => {
    if (document.title !== appName) {
      document.title = appName;
    }
  }, [appName]);

  return { appName, shortName };
}
