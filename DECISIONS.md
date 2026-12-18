# DECISIONS

## Retry strategiyası
- Yalnız 429 və 503 təkrar edilir (müvəqqəti xətalar). 404 kimi kodlar təkrarla düzəlmir, dərhal xəta verilir.
- Eksponensial backoff (1, 2, 4, 8 san.): server yüklüdürsə ona nəfəs almağa vaxt verir.
- Jitter (0-1 san. təsadüfi): bütün klientlər eyni anda qayıdıb serveri yenidən çökdürməsin.
- 429-da `Retry-After` başlığı varsa, ona hörmət edirik.

## Səhifələmə
Server 404 vermir, ona görə "boş səhifə gələnə qədər oxu" qaydası istifadə olunur.

## Idempotentlik
- `PRIMARY KEY (sensor, day)` + `INSERT ... ON CONFLICT DO UPDATE` (upsert).
- Alternativ `DELETE + INSERT` rədd edildi: iki addım arasında xəta olsa data itə bilər, upsert tək əməliyyatdır.

## Qatlar
Bronze (xam JSON) → Silver (təmiz Parquet) → Gold (sensor/gün aqreqasiyası) → DuckDB.

## Airflow
`catchup=True`, 1-7 noyabr (7 run), `retries=2`, `max_active_runs=1`.