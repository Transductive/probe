import { useEffect, useState } from "react";
import { requestJson } from "./catalogApi";

export interface Resource<T> {
  data?: T;
  error?: string;
  loading: boolean;
}

export function useCollection<T>(
  url: string | undefined,
  revision: number,
): Resource<T> {
  const [state, setState] = useState<
    Resource<T> & { url: string; revision: number }
  >();
  useEffect(() => {
    if (!url) return;
    const controller = new AbortController();
    setState({ url, revision, loading: true });
    requestJson<T>(url, { signal: controller.signal })
      .then((data) => {
        if (!controller.signal.aborted)
          setState({ url, revision, data, loading: false });
      })
      .catch((err: unknown) => {
        if (!controller.signal.aborted)
          setState({
            url,
            revision,
            error: err instanceof Error ? err.message : "Unable to load.",
            loading: false,
          });
      });
    return () => controller.abort();
  }, [url, revision]);
  if (!url) return { loading: false };
  return state?.url === url && state.revision === revision
    ? state
    : { loading: true };
}
