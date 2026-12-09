# Panel (UI-02)

React paneli: canlı log akışı, alarm listesi, aksiyon geçmişi ve KPI kartları. Veriyi Panel API'nin
(`panel/api.py`) `/ws` WebSocket'inden alır. Bağlantı koparsa artan aralıkla (1 sn'den 10 sn'ye)
yeniden bağlanır, sunucunun gönderdiği snapshot ile aradaki boşluğu kapatır.

## Derleme

Node.js 24 gerekir. Bir kez derlenir. Panel API `dist/` klasörünü kendi portundan sunar:

```bash
cd panel/web
npm ci
npm run build          # dist/ -> http://localhost:8001 (profil demo veya hdfs)
```

`dist/` git dışındadır. Derlenmemişse API çalışmaya devam eder, yalnızca `/` 404 döner.

## Geliştirme

```bash
npm run dev            # http://localhost:5173; /api ve /ws compose'daki panel-api'ye (8001) yönlenir
npm test               # durum ve KPI hesabı (src/state.js), node --test
```

## KPI'lar

Hepsi son 200 kayıt üzerinden hesaplanır (sunucu tamponuyla aynı):

| Kart | Hesap | Ölçüt |
|---|---|---|
| Tespit gecikmesi p95 | `alert_time - event_time` | K5 |
| Uygulanan aksiyonlar | `status` success ya da failed (korumaya takılan `skipped_*` kararlar sayılmaz) | – |
| Tespit → iyileştirme p95 | `finished_at - alert_time`, yalnızca `status = success` ve `action != none` | K6 |
| Panel gecikmesi p95 | ekrana geliş − `alert_time`, yalnızca canlı (snapshot dışı) alarmlar | K10 (resmi ölçüm EXP-06) |

## Erişilebilirlik

Klavye: "İçeriğe geç" bağlantısı, odak halkası görünür, kaydırılabilir bölgeler `Tab` ile odaklanıp
ok tuşlarıyla kaydırılır. Log akışı "Duraklat" ile durdurulur. Yeni alarmlar ekran okuyucuya
`aria-live` ile duyurulur, log akışı duyurulmaz. Renk çiftleri WCAG AA kontrastını geçer. Durum
yalnızca renkle değil, metinle de verilir.
