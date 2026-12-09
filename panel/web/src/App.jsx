import { useEffect, useReducer, useState } from "react";

import { LIMIT, initialState, kpis, reduce } from "./state.js";

const MAX_BACKOFF_MS = 10_000;

// Bağlantı koparsa (sunucu yeniden başladı, yavaş istemci için 1013) artan aralıkla yeniden
// bağlanır; sunucu her bağlantıda önce snapshot gönderir, aradaki boşluk böyle kapanır.
function usePanelSocket(dispatch) {
  const [status, setStatus] = useState("connecting");
  useEffect(() => {
    let ws;
    let timer;
    let delay = 1000;
    let stopped = false;
    const connect = () => {
      setStatus("connecting");
      ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
      ws.onopen = () => {
        delay = 1000;
        setStatus("open");
      };
      ws.onmessage = (e) => dispatch({ ...JSON.parse(e.data), received: Date.now() });
      ws.onclose = () => {
        if (stopped) return;
        setStatus("closed");
        timer = setTimeout(connect, delay);
        delay = Math.min(delay * 2, MAX_BACKOFF_MS);
      };
    };
    connect();
    return () => {
      stopped = true;
      clearTimeout(timer);
      ws.close();
    };
  }, [dispatch]);
  return status;
}

const time = (iso) =>
  iso ? new Date(iso).toLocaleTimeString("tr-TR", { hour12: false }) : "–";
const secs = (ms) =>
  ms == null ? "–" : `${(ms / 1000).toLocaleString("tr-TR", { maximumFractionDigits: 1 })} sn`;
const num = (x) => x.toLocaleString("tr-TR", { maximumFractionDigits: 3 });

const STATUS_TEXT = {
  connecting: "Bağlanıyor…",
  open: "Canlı",
  closed: "Bağlantı koptu, yeniden deneniyor…",
};

const ACTION_STATUS = {
  success: ["Başarılı", "ok"],
  failed: ["Başarısız", "bad"],
  skipped_unknown: ["Atlandı: tip yok", "warn"],
  skipped_duplicate: ["Atlandı: tekrar", "warn"],
  skipped_disabled: ["Atlandı: kapalı", "warn"],
  skipped_not_allowlisted: ["Atlandı: izinli değil", "warn"],
  skipped_cooldown: ["Atlandı: bekleme", "warn"],
  skipped_rate_limit: ["Atlandı: sınır", "warn"],
};

function Kpi({ label, value, hint }) {
  return (
    <div className="kpi">
      <dt>{label}</dt>
      <dd>
        <span className="kpi-value">{value}</span>
        {hint && <span className="kpi-hint">{hint}</span>}
      </dd>
    </div>
  );
}

// Kaydırılabilir bölge klavyeyle de kaydırılabilsin diye odaklanabilir (tabIndex=0).
function Panel({ id, title, count, actions, children }) {
  return (
    <section className="panel" aria-labelledby={id}>
      <div className="panel-head">
        <h2 id={id}>
          {title} <span className="count">({count})</span>
        </h2>
        {actions}
      </div>
      <div className="scroll" tabIndex={0} role="region" aria-labelledby={id}>
        {children}
      </div>
    </section>
  );
}

function Empty({ cols, text }) {
  return (
    <tr>
      <td colSpan={cols} className="empty">
        {text}
      </td>
    </tr>
  );
}

function AlertsTable({ alerts }) {
  return (
    <table>
      <caption className="sr-only">En yeni alarm en üstte</caption>
      <thead>
        <tr>
          <th scope="col">Saat</th>
          <th scope="col">Kaynak</th>
          <th scope="col">Oturum</th>
          <th scope="col">Tür</th>
          <th scope="col" className="num">Risk / eşik</th>
        </tr>
      </thead>
      <tbody>
        {alerts.length === 0 && <Empty cols={5} text="Henüz alarm yok." />}
        {alerts.map((a) => (
          <tr key={a.alert_id}>
            <td>{time(a.alert_time)}</td>
            <td>{a.source}</td>
            <td className="mono">{a.session_key}</td>
            <td>{a.kind === "deeplog" ? "DeepLog" : "Yenilik"}</td>
            <td className="num">
              {num(a.risk_score)} / {num(a.threshold)}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function ActionsTable({ actions }) {
  return (
    <table>
      <caption className="sr-only">En yeni aksiyon en üstte</caption>
      <thead>
        <tr>
          <th scope="col">Saat</th>
          <th scope="col">Hedef</th>
          <th scope="col">Arıza</th>
          <th scope="col">Aksiyon</th>
          <th scope="col">Durum</th>
          <th scope="col" className="num">Süre</th>
        </tr>
      </thead>
      <tbody>
        {actions.length === 0 && <Empty cols={6} text="Henüz aksiyon yok." />}
        {actions.map((a) => {
          const [text, tone] = ACTION_STATUS[a.status] ?? [a.status, "warn"];
          return (
            <tr key={a.action_id}>
              <td>{time(a.finished_at)}</td>
              <td>{a.target ?? "–"}</td>
              <td>{a.fault_type}</td>
              <td className="mono wrap">
                {a.action}
                {a.dry_run && <span className="tag">dry-run</span>}
              </td>
              <td>
                <span className={`badge ${tone}`} title={a.detail ?? a.status}>
                  {text}
                </span>
              </td>
              <td className="num">{secs(Date.parse(a.finished_at) - Date.parse(a.alert_time))}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}

function LogList({ logs }) {
  if (logs.length === 0) return <p className="empty">Henüz log yok.</p>;
  return (
    <ol className="logs">
      {logs.map((l) => (
        <li key={l.id}>
          <span className="log-time">{time(l.event_time)}</span>
          <span className={`log-level ${(l.level ?? "").toLowerCase()}`}>{l.level ?? "–"}</span>
          <span className="log-source">{l.source}</span>
          <span className="log-msg">{l.message}</span>
        </li>
      ))}
    </ol>
  );
}

export default function App() {
  const [state, dispatch] = useReducer(reduce, initialState);
  const status = usePanelSocket(dispatch);
  const [frozenLogs, setFrozenLogs] = useState(null); // duraklatılınca akan liste sabitlenir
  const k = kpis(state);
  const latest = state.alerts[0];
  const logs = frozenLogs ?? state.logs;

  return (
    <>
      <a className="skip" href="#main">
        İçeriğe geç
      </a>
      <header>
        <h1>DeepLog Panel</h1>
        <p className={`conn ${status}`} role="status">
          <span className="dot" aria-hidden="true" />
          {STATUS_TEXT[status]}
        </p>
      </header>
      {/* Ekran okuyucuya yalnızca yeni alarmlar duyurulur; log akışı duyurulmaz. */}
      <p className="sr-only" aria-live="polite">
        {latest ? `Son alarm ${time(latest.alert_time)}: ${latest.source}, ${latest.kind}` : ""}
      </p>
      <main id="main">
        <dl className="kpis" aria-label={`Göstergeler, son ${LIMIT} kayıt üzerinden`}>
          <Kpi label="Alarmlar" value={k.alerts} />
          <Kpi
            label="Uygulanan aksiyonlar"
            value={k.actions}
            hint={k.actions ? `${k.succeeded} başarılı` : null}
          />
          <Kpi label="Tespit gecikmesi p95" value={secs(k.detectP95)} hint="olay → alarm" />
          <Kpi label="Tespit → iyileştirme p95" value={secs(k.remediateP95)} hint="alarm → aksiyon bitti" />
          <Kpi label="Panel gecikmesi p95" value={secs(k.panelP95)} hint="alarm → ekran" />
        </dl>
        <div className="grid">
          <Panel id="alerts-title" title="Alarmlar" count={state.alerts.length}>
            <AlertsTable alerts={state.alerts} />
          </Panel>
          <Panel id="actions-title" title="Aksiyon geçmişi" count={state.actions.length}>
            <ActionsTable actions={state.actions} />
          </Panel>
        </div>
        <Panel
          id="logs-title"
          title="Canlı log akışı"
          count={logs.length}
          actions={
            <button
              type="button"
              aria-pressed={frozenLogs !== null}
              onClick={() => setFrozenLogs(frozenLogs ? null : state.logs)}
            >
              {frozenLogs ? "Sürdür" : "Duraklat"}
            </button>
          }
        >
          <LogList logs={logs} />
        </Panel>
      </main>
    </>
  );
}
