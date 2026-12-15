# binance_dl

Binance geçmiş mum (kline) verisini hız limitlerine uyarak indirir ve Parquet'e yazar.

## Kurulum

```
pip install -r requirements.txt
```

Python 3.11+ gerekir (3.13'te test edildi).

## Kullanım

Önce küçük bir deneme:

```
python -m binance_dl --market um --symbols BTCUSDT --tfs 1h --months 1 --out ./data_test
```

Tam indirme:

```
python -m binance_dl --market um --symbols BTCUSDT ETHUSDT --tfs 5m 15m 30m 1h 2h 4h --months 12 --out ./data
```

Tüm USDT perpetual coinleri (exchangeInfo'dan otomatik):

```
python -m binance_dl --market um --all-symbols --quote USDT --tfs 5m 15m 30m 1h 2h 4h --months 12 --out ./data
```

Delist olmuş sembollerin geçmişini de eklemek için:

```
python -m binance_dl --market um --all-symbols --quote USDT --include-delisted --tfs 1h --months 24 --out ./data
```

> Tüm semboller ciddi bir indirme hacmi oluşturur: `--all-symbols` + 6 TF + 12 ay ≈ 40 bin görev.
> Önce tek TF/tek ay ile deneyin; `--concurrency` ve `--max-weight-ratio` ile hızı kontrol edin.

Mevcut dosyaları indirmeden doğrulamak için `--verify-only`.

| Argüman | Varsayılan | Anlamı |
|---|---|---|
| `--market` | `um` | `um` = USDⓈ-M futures, `spot` |
| `--symbols` | `BTCUSDT ETHUSDT` | Semboller; `--all-symbols` ile birlikte seçilen listeye eklenir |
| `--all-symbols` | | `exchangeInfo`'dan filtreye uyan tüm sembolleri indirir |
| `--quote` | `USDT` | `--all-symbols` için quote asset filtresi (birden fazla verilebilir) |
| `--include-delisted` | | `--all-symbols` ile: vision'da aylık verisi olan delist sembolleri de ekler |
| `--tfs` | `5m 15m 30m 1h 2h 4h` | Zaman dilimleri |
| `--months` | `12` | İçinde bulunulan aydan ÖNCEKİ tam ay sayısı (içinde bulunulan ay ayrıca eklenir) |
| `--out` | `./data` | Çıktı klasörü |
| `--concurrency` | `4` | Eşzamanlı indirme |
| `--max-weight-ratio` | `0.5` | REST dakikalık ağırlık limitinin kullanılacak oranı |
| `--no-current-month` | | İçinde bulunulan ayı atla |
| `--no-fill-gaps` | | REST ile boşluk doldurmayı atla |
| `--verify-only` | | Sadece doğrula ve raporla (`--all-symbols` ile çıktı klasörlerinden sembolleri bulur, ağa çıkmaz) |

**Sembol seçimi.** `--all-symbols` yalnızca `quote` filtresine uyan **PERPETUAL** sözleşmeleri ve `TRADING`
durumundakileri seçer; teslimat (quarterly) sözleşmeleri atlanır. `spot` piyasasında contractType alanı
olmadığı için bu filtre uygulanmaz. `--include-delisted`, `data.binance.vision` S3 listesini de tarayıp
exchangeInfo'da artık görünmeyen sembolleri ekler (liste 1000'lik sayfalar hâlinde okunur).

Çıkış kodları: `0` başarılı, `1` bazı görevler hata verdi, `2` ban/engelleme nedeniyle durduruldu.

## Çıktı

```
<out>/tf=5m/symbol=BTCUSDT/2026-01.parquet
<out>/tf=1h/symbol=ETHUSDT/2026-12.parquet
<out>/binance_dl.log
<out>/.state/state.json      # tamamlanan aylar, doldurulamayan boşluklar, ban bitişi
```

Şema: `symbol, timestamp (UTC, açılış zamanı), open, high, low, close, volume, taker_buy, quote_volume, trades`.
`delta = 2*taker_buy - volume`.

DuckDB ile okuma:

```sql
SELECT * FROM read_parquet('data/tf=5m/symbol=BTCUSDT/*.parquet');
-- tüm sembol ve TF'ler (DuckDB tf bölümünü klasör adından otomatik ekler):
SELECT * FROM read_parquet('data/tf=*/symbol=*/*.parquet');
-- dosya şemasını birebir istiyorsan:
SELECT * FROM read_parquet('data/tf=5m/symbol=BTCUSDT/*.parquet', hive_partitioning=false);
```

## Nasıl çalışır

1. **Ana kaynak:** `data.binance.vision` aylık zip'leri; her zip `.CHECKSUM` (sha256) ile doğrulanır.
2. **İçinde bulunulan ay** (ve henüz aylık zip'i yayınlanmamış önceki ay): günlük zip'ler, ardından REST ile
   yalnızca **kapanmış** son muma kadar tamamlanır. Bu kısım her çalıştırmada kaldığı yerden devam eder.
3. **Boşluk doldurma:** Eksik mumlar REST ile denenir. REST'te de yoksa (borsa bakımı gibi) boşluk
   `.state/state.json`'a kalıcı olarak işaretlenir ve tekrar denenmez.
4. Çalıştırma sonunda sembol x TF raporu basılır: satır, beklenen satır, eksik, hizasız zaman damgası, OHLC tutarsızlığı.

## IP banına düşmeme

- Limitler IP bazlıdır; tüm iş parçacıkları **tek** ortak hız sınırlayıcıyı paylaşır.
- Başlangıçta `exchangeInfo`'dan `REQUEST_WEIGHT` limiti okunur (okunamazsa muhafazakâr 1200/dk).
  Kullanılan bütçe bu limitin `--max-weight-ratio` oranıdır.
- Her REST yanıtındaki `X-MBX-USED-WEIGHT-1M` başlığı sunucunun gerçek sayacı olarak kullanılır.
- **429:** `Retry-After` kadar tüm istekler bekler (başlık yoksa sonraki UTC dakikasına kadar).
- **418:** her şey hemen durur, ban bitişi `.state/state.json`'a yazılır. Ban bitmeden yeniden başlatırsanız
  araç hiç istek göndermeden çıkar.
- **403:** 60 sn bekleyip bir kez daha dener, tekrarlanırsa durur. **451** (bölge engeli) hemen durur.
- 5xx ve ağ hataları: üstel geri çekilme + jitter, en fazla 5 deneme. 404 tekrar denenmez.
- Proxy, IP döndürme veya limit atlatma yoktur; amaç limitlerin altında kalmaktır.

## Testler

```
python -m pytest -q
```

Testler gerçek ağa çıkmaz: sahte Binance sunucusu (`httpx.MockTransport`) ve sahte saat kullanır.
