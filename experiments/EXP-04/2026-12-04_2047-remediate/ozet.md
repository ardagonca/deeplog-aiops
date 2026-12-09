# EXP-04 Özeti: 2026-12-04_2047-remediate

`remediation.exp04_report` üretir; elle düzenlenmez.

- **K7** (otonom iyileştirme başarısı, hedef >= %90): 80/80 = 100.0% (95% Wilson 0.954–1.000)

| Senaryo | Başarı (Wilson 95%) | Doğru tip | Arıza önlendi | K6 p50 / p95 (sn) | Sinyal → komut p95 / en kötü (sn) | Herhangi alarm → komut p95 (sn) | TTR p50 / p95 (sn) |
|---|---|---|---|---|---|---|---|
| Disk dolması | 20/20 (0.84–1.00) | 20 | 20 | 1.6 / 3.4 | 6.6 / 6.6 | 47.9 | 62.7 / 64.6 |
| Bellek sızıntısı | 20/20 (0.84–1.00) | 20 | 0 | 0.8 / 1.5 | 11.7 / 11.8 | 74.0 | 81.3 / 83.5 |
| Süreç öldürme | 20/20 (0.84–1.00) | 20 | 0 | 0.2 / 0.7 | 10.2 / 10.3 | 10.2 | 11.6 / 14.6 |
| Yanıt vermeme | 20/20 (0.84–1.00) | 20 | 0 | 5.6 / 6.1 | 2.2 / 2.6 | 2.2 | 12.2 / 13.7 |
