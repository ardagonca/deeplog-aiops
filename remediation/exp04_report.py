"""EXP-04 raporu: koşu kayıtlarını (runs.jsonl) alerts ve actions topic'leriyle birleştirir.

Kullanım: uv run --group ml python -m remediation.exp04_report experiments/EXP-04/<dizin> [...]
(alerts ve actions 7 gün saklanır; rapor o süre içinde üretilmelidir.)

İki "ilk alarm" ölçütü raporlanır:
- herhangi bir alarm: arıza dışı arka plan yanlış alarmları (normal yükte ~%0,3) bunu erkene
  çeker;
- arıza sinyali: eğitimde hiç görülmemiş bir olayla (event_id = UNKNOWN: uyarı, hata, zaman aşımı,
  bağlantı reddi) tetiklenen ilk DeepLog alarmı. Normal yükte UNKNOWN alarmı görülmediği için
  (EXP-05) arızanın tespit anı budur.
Zamanlar alarm/aksiyon kayıtlarındaki zamanlardır (Docker sanal makinesi saati; host ile farkı
~0,1 sn ölçüldü). Arıza anı host saatiyle ölçülmüştür.
"""

import json
import statistics
import sys
import uuid
from datetime import datetime
from pathlib import Path

from ml.metrics import wilson


def ts(s: str | None) -> float | None:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else None


def read_topics(bootstrap: str = "127.0.0.1:9092", idle_s: float = 10) -> tuple[list, list]:
    from confluent_kafka import Consumer

    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"exp04-report-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    c.subscribe(["alerts", "actions"])
    alerts, actions, quiet = [], [], 0.0
    while quiet < idle_s:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            quiet += 1
            continue
        quiet = 0.0
        x = json.loads(msg.value())
        if msg.topic() == "alerts" and x["source"].startswith("demo"):
            alerts.append(x)
        elif msg.topic() == "actions" and x["target"] == "demo-app":
            actions.append(x)
    c.close()
    return alerts, actions


def pct(v, q):
    v = sorted(x for x in v if x is not None)
    return round(v[min(len(v) - 1, int(q * (len(v) - 1)))], 3) if v else None


def analyse(runs: list[dict], alerts: list[dict], actions: list[dict], timeout: float) -> list:
    alerts = sorted(alerts, key=lambda a: a["alert_time"])
    out = []
    for i, r in enumerate(runs):
        t0 = ts(r["inject_time"])
        t1 = min(t0 + timeout, ts(runs[i + 1]["inject_time"]) if i + 1 < len(runs) else 1e18)
        win = [a for a in alerts if t0 <= ts(a["alert_time"]) < t1]
        signal = [a for a in win if a["kind"] == "deeplog" and a["event_id"] == "UNKNOWN"]
        acted = sorted(
            (a for a in actions if a["status"] == "success" and a["action"] != "none"
             and t0 <= ts(a["started_at"]) < t1),
            key=lambda a: a["started_at"],
        )  # fmt: skip
        first_any = ts(win[0]["alert_time"]) if win else None
        first_sig = ts(signal[0]["alert_time"]) if signal else None
        fail = ts(r["failure_time"])
        a = acted[0] if acted else None
        rec = {
            **r,
            "first_alert_any_s": round(first_any - t0, 3) if first_any else None,
            "first_alert_signal_s": round(first_sig - t0, 3) if first_sig else None,
            "lead_signal_s": round(fail - first_sig, 3) if fail and first_sig else None,
            "lead_any_s": round(fail - first_any, 3) if fail and first_any else None,
        }
        if a:
            start = ts(a["started_at"])
            rec |= {
                "signal_to_command_s": round(start - first_sig, 3) if first_sig else None,
                "any_to_command_s": round(start - first_any, 3) if first_any else None,
                "k6_s": round(ts(a["finished_at"]) - ts(a["alert_time"]), 3),
            }
        out.append(rec)
    return out


def _wilcoxon(v):
    if len(v) < 6:
        return None
    from scipy.stats import wilcoxon

    return float(wilcoxon(v, alternative="greater").pvalue)


def summarize(recs: list[dict]) -> dict:
    summary = {}
    for s in dict.fromkeys(r["scenario"] for r in recs):
        rs = [r for r in recs if r["scenario"] == s]
        if rs[0]["mode"] == "remediate":
            k = sum(r["success"] for r in rs)
            lo, hi = wilson(k, len(rs))
            summary[s] = {
                "kosu": len(rs),
                "basari": k,
                "basari_wilson95": [round(lo, 3), round(hi, 3)],
                "dogru_ariza_tipi": sum(r["fault_type_ok"] for r in rs),
                "arizasiz_onlendi": sum(r["prevented_failure"] for r in rs),
                "k6_p50": pct([r.get("k6_s") for r in rs], 0.5),
                "k6_p95": pct([r.get("k6_s") for r in rs], 0.95),
                "sinyal_komut_max": max(
                    (
                        r["signal_to_command_s"]
                        for r in rs
                        if r.get("signal_to_command_s") is not None
                    ),
                    default=None,
                ),  # fmt: skip
                "sinyal_komut_p95": pct([r.get("signal_to_command_s") for r in rs], 0.95),
                "herhangi_komut_p95": pct([r.get("any_to_command_s") for r in rs], 0.95),
                "ttr_p50": pct([r["ttr_s"] for r in rs], 0.5),
                "ttr_p95": pct([r["ttr_s"] for r in rs], 0.95),
            }
        else:
            leads = [r["lead_signal_s"] for r in rs if r["lead_signal_s"] is not None]
            summary[s] = {
                "kosu": len(rs),
                "olculen": len(leads),
                "onceden": sum(v > 0 for v in leads),  # alarm arızadan önce
                "oncu_medyan_s": round(statistics.median(leads), 3) if leads else None,
                "oncu_min_s": min(leads, default=None),
                "oncu_max_s": max(leads, default=None),
                "wilcoxon_p_buyuk_0": _wilcoxon(leads),
            }
    return summary


NAMES = {"disk": "Disk dolması", "leak": "Bellek sızıntısı", "kill": "Süreç öldürme",
         "hang": "Yanıt vermeme"}  # fmt: skip


def to_markdown(name: str, summary: dict, recs: list[dict]) -> str:
    """ozet.md: remediation.exp04_report üretir; elle düzenlenmez."""
    f = lambda v: "–" if v is None else f"{v:.1f}"  # noqa: E731
    lines = [f"# {name}", "", "`remediation.exp04_report` üretir; elle düzenlenmez.", ""]
    if recs and recs[0]["mode"] == "remediate":
        k, n = sum(r["success"] for r in recs), len(recs)
        lo, hi = wilson(k, n)
        lines += [
            f"- **K7** (otonom iyileştirme başarısı, hedef >= %90): {k}/{n} = {k / n:.1%} "
            f"(95% Wilson {lo:.3f}–{hi:.3f})",
            "",
            "| Senaryo | Başarı (Wilson 95%) | Doğru tip | Arıza önlendi | K6 p50 / p95 (sn) "
            "| Sinyal → komut p95 / en kötü (sn) | Herhangi alarm → komut p95 (sn) "
            "| TTR p50 / p95 (sn) |",
            "|---|---|---|---|---|---|---|---|",
        ]
        for s, v in summary.items():
            lo, hi = v["basari_wilson95"]
            lines.append(
                f"| {NAMES.get(s, s)} | {v['basari']}/{v['kosu']} ({lo:.2f}–{hi:.2f}) "
                f"| {v['dogru_ariza_tipi']} | {v['arizasiz_onlendi']} "
                f"| {f(v['k6_p50'])} / {f(v['k6_p95'])} "
                f"| {f(v['sinyal_komut_p95'])} / {f(v['sinyal_komut_max'])} "
                f"| {f(v['herhangi_komut_p95'])} | {f(v['ttr_p50'])} / {f(v['ttr_p95'])} |"
            )
    else:
        lines += [
            "| Senaryo | Koşu | Ölçülen | Arızadan önce | Öncü süre medyan (sn) | min / max (sn) "
            "| Wilcoxon p (medyan > 0) |",
            "|---|---|---|---|---|---|---|",
        ]
        for s, v in summary.items():
            p = v["wilcoxon_p_buyuk_0"]
            lines.append(
                f"| {NAMES.get(s, s)} | {v['kosu']} | {v['olculen']} | {v['onceden']} "
                f"| {f(v['oncu_medyan_s'])} "
                f"| {f(v['oncu_min_s'])} / {f(v['oncu_max_s'])} "
                f"| {'–' if p is None else f'{p:.2e}'} |"
            )
    return "\n".join(lines) + "\n"


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    dirs = [Path(p) for p in sys.argv[1:]]
    alerts, actions = read_topics()
    for d in dirs:
        runs = [json.loads(line) for line in (d / "runs.jsonl").open(encoding="utf-8")]
        recs = analyse(runs, alerts, actions, timeout=240)
        summary = summarize(recs)
        (d / "runs_enriched.jsonl").write_text(
            "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in recs),
            encoding="utf-8", newline="\n",
        )  # fmt: skip
        (d / "summary.json").write_text(
            json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n"
        )
        md = to_markdown(f"EXP-04 Özeti: {d.name}", summary, recs)
        (d / "ozet.md").write_text(md, encoding="utf-8", newline="\n")
        print(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
