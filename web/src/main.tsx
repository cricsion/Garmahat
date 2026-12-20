import React from 'react';
import { createRoot } from 'react-dom/client';
import App from './App.js';
import './styles.css';

// A malformed persisted token must never brick the app: catch render errors,
// clear the offending auth state and offer a reload.
class ErrorBoundary extends React.Component<{ children: React.ReactNode }, { error: Error | null }> {
  constructor(props: any) {
    super(props);
    this.state = { error: null };
  }
  static getDerivedStateFromError(error: Error) { return { error }; }
  render() {
    if (!this.state.error) return this.props.children;
    return (
      <div style={{ fontFamily: 'system-ui', padding: 24 }}>
        <h2>Something went wrong</h2>
        <p style={{ color: '#b91c1c' }}>{String(this.state.error.message)}</p>
        <button onClick={() => { try { localStorage.removeItem('garmahat:active-token'); localStorage.removeItem('garmahat:active-user'); localStorage.removeItem('garmahat_offline_queue_v1'); } catch { /* storage blocked */ } location.reload(); }}>
          Clear saved token &amp; reload
        </button>
      </div>
    );
  }
}

createRoot(document.getElementById('root')!).render(
  <React.StrictMode><ErrorBoundary><App /></ErrorBoundary></React.StrictMode>,
);
