import { useEffect, useState, useCallback, useRef } from "react";

/**
 * Hook for polling data at a fixed interval.
 */
export function usePolling<T>(
  fetcher: () => Promise<T>,
  intervalMs: number = 5000
): { data: T | null; error: string | null; loading: boolean; refresh: () => void } {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const mountedRef = useRef(true);

  const doFetch = useCallback(async () => {
    try {
      const result = await fetcher();
      if (mountedRef.current) {
        setData(result);
        setError(null);
      }
    } catch (err: any) {
      if (mountedRef.current) {
        setError(err.message || "Unknown error");
      }
    } finally {
      if (mountedRef.current) {
        setLoading(false);
      }
    }
  }, [fetcher]);

  useEffect(() => {
    mountedRef.current = true;
    doFetch();

    const interval = setInterval(doFetch, intervalMs);
    return () => {
      mountedRef.current = false;
      clearInterval(interval);
    };
  }, [doFetch, intervalMs]);

  return { data, error, loading, refresh: doFetch };
}
