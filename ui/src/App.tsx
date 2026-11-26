import { useEffect, useState } from "react";
import { RunList } from "./RunList";
import { RunDetail } from "./RunDetail";

// Routes: #/ (runs) and #/runs/<workflow-id>.
function useRoute(): string {
  const [hash, setHash] = useState(location.hash);
  useEffect(() => {
    const on = () => setHash(location.hash);
    addEventListener("hashchange", on);
    return () => removeEventListener("hashchange", on);
  }, []);
  return hash;
}

export function App() {
  const route = useRoute();
  const m = route.match(/^#\/runs\/(.+)$/);
  return (
    <div className="shell">
      <header className="top">
        <a href="#/" className="brand" aria-label="DurableFlow, all runs">
          <svg width="22" height="22" viewBox="0 0 16 16" aria-hidden="true">
            <rect width="16" height="16" rx="3" fill="var(--run)" />
            <path d="M4 4v8M8 4v8M12 4v8" stroke="white" strokeWidth="1.6" />
          </svg>
          DurableFlow
        </a>
        {m && (
          <a href="#/" className="back">
            All runs
          </a>
        )}
      </header>
      <main>{m ? <RunDetail workflowId={decodeURIComponent(m[1])} /> : <RunList />}</main>
    </div>
  );
}
