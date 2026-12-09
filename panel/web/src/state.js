// Panel durumu: WebSocket mesajlarını listelere işler ve KPI'ları hesaplar. React'ten bağımsız
// olduğu için `node --test` ile test edilir.

export const LIMIT = 200; // sunucunun PANEL_BUFFER varsayılanıyla aynı
const KEYS = { alerts: "alert_id", actions: "action_id", logs: "id" };
const CHANNELS = { alert: "alerts", action: "actions", log: "logs" };

export const initialState = { alerts: [], actions: [], logs: [], panelLatencies: [] };

// Listeler en yeni başta tutulur; sunucu snapshot'ı en eski başta gönderir.
export function reduce(state, msg) {
  if (msg.type === "snapshot") {
    const next = { ...state };
    for (const c of Object.values(CHANNELS)) next[c] = [...(msg.data[c] ?? [])].reverse();
    return next;
  }
  const channel = CHANNELS[msg.type];
  if (!channel) return state;
  const key = KEYS[channel];
  // Sunucu snapshot'tan önce kuyruğa bağlanır: aynı kayıt iki kez gelebilir
  if (state[channel].some((d) => d[key] === msg.data[key])) return state;
  const next = { ...state, [channel]: [msg.data, ...state[channel]].slice(0, LIMIT) };
  if (msg.type === "alert" && msg.received != null) {
    // K10: alarm üretildi → ekrana geldi (aynı makinedeki saatler)
    const ms = msg.received - Date.parse(msg.data.alert_time);
    next.panelLatencies = [ms, ...state.panelLatencies].slice(0, LIMIT);
  }
  return next;
}

// En yakın sıra yöntemi; boş listede null.
export function percentile(values, p) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.max(0, Math.ceil((p / 100) * sorted.length) - 1)];
}

const span = (from, to) => Date.parse(to) - Date.parse(from);

export function kpis(state) {
  // Yalnızca çalıştırılan aksiyonlar: korumaya takılan (skipped_*) kararlar da aksiyon adı taşır
  const run = state.actions.filter(
    (a) => a.action !== "none" && (a.status === "success" || a.status === "failed"),
  );
  const ok = run.filter((a) => a.status === "success");
  return {
    alerts: state.alerts.length,
    actions: run.length,
    succeeded: ok.length,
    detectP95: percentile(state.alerts.map((a) => span(a.event_time, a.alert_time)), 95), // K5
    remediateP95: percentile(ok.map((a) => span(a.alert_time, a.finished_at)), 95), // K6
    panelP95: percentile(state.panelLatencies, 95), // K10
  };
}
