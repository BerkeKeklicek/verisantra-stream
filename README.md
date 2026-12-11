# VeriSantra Stream

**İddaa oranlarını gerçek zamanlı izleyen bir veri akışı boru hattı.** Maç öncesi oranlar
Kafka'ya akar, PySpark Structured Streaming her bahis seçeneğinin açılış fiyatını ve
değişimlerini durum tutarak (stateful) izler. Ani düşüş ve yükselişler uyarıya dönüşür.
Sonuçlar Parquet veri gölüne ve PostgreSQL'e yazılır, canlı bir panelde gösterilir.

> Maç öncesi bir oranın 40 dakikada 2.10'dan 1.75'e çökmesi genelde sahadan bir haber
> demektir (sakatlık, kadro sızıntısı). Saatlik snapshot'lar bu anı kaçırır, bir stream
> kaçırmaz.

Proje Büyük Veri Analitiği dersi kapsamında hazırlandı. Kafka, Spark Structured Streaming,
Parquet ve PostgreSQL'in her birinin sistemde gerçek bir görevi var.

## Mimari

```mermaid
flowchart LR
    subgraph Kaynak
        L[Canlı poller<br/>Nesine bülteni]
        R[Replay<br/>Parquet arşivi]
    end
    subgraph Kafka
        T1[(odds.raw)]
        T2[(events.raw<br/>compacted)]
        T3[(odds.changes)]
        T4[(odds.alerts)]
    end
    subgraph Spark Structured Streaming
        Q1[bronze<br/>ham kayıt]
        Q2[movements<br/>applyInPandasWithState]
        Q3[activity<br/>15 dk pencere + watermark]
        Q4[events<br/>upsert]
    end
    subgraph Depolama
        P[(Parquet gölü<br/>bronze / silver / gold)]
        DB[(PostgreSQL)]
    end
    L --> T1 & T2
    R --> T1 & T2
    T1 --> Q1 --> P
    T1 --> Q2
    Q2 --> T3 & T4
    Q2 --> P & DB
    T3 --> Q3 --> P & DB
    T2 --> Q4 --> DB
    DB --> D[Streamlit panel]
```

| Katman | Ne yapıyor | Dersteki karşılığı |
|---|---|---|
| **Kafka** (KRaft, Zookeeper'sız) | 4 topic. Anahtar `event:market:outcome` olduğu için bir seçeneğin tüm geçmişi aynı partition'a ve sırayla düşer. `events.raw` compacted: her maçın sadece son hali tutulur. | topic, partition, anahtar, sıralama garantisi, log compaction, consumer offset |
| **Spark: movements** | Her seçenek için açılış fiyatı, son fiyat ve değişim sayısı durumda (state) tutulur. Fiyat değişince satır üretilir, eşik aşılınca uyarı verilir. Durum 3 gün güncellenmezse event-time timeout ile silinir. | `applyInPandasWithState`, RocksDB state store, watermark, checkpoint |
| **Spark: activity** | `odds.changes` topic'ini tekrar okur. 15 dakikalık pencerelerde piyasa hareketliliğini hesaplar, pencere watermark geçince kesinleşir. | event-time windowing, append mode, iki aşamalı streaming |
| **Parquet** | `bronze/odds` ham veri, `silver/odds_changes` sadece değişimler, `gold/market_activity` özetler. Hepsi gün (`dt`) ve pazara göre bölümlenmiş. | medallion mimarisi, partitioning, sütunsal format |
| **PostgreSQL** | Serving katmanı: `odds_latest`, `odds_movements`, `alerts`, `market_activity`, `events`. Her yazım idempotent (upsert / `ON CONFLICT`), Spark bir batch'i yeniden çalıştırsa bile kayıt çiftlenmez. | serving layer, exactly-once'a yakın yazım |

## Hızlı başlangıç

Gereken tek şey [Docker Desktop](https://www.docker.com/products/docker-desktop/). API anahtarı ya da hesap gerekmez.

```bash
cp .env.example .env                       # isteğe bağlı, varsayılanlar yeterli
docker compose --profile replay up --build
```

- **Panel:** http://localhost:8501
- **Spark UI:** http://localhost:4040 (Structured Streaming sekmesi)
- **PostgreSQL:** `localhost:5432` (kullanıcı/şifre: `verisantra`)
- **Kafka (host'tan):** `localhost:29092`

Replay modu kurgusal 3 lig ve 45 maçlık sentetik bir arşiv üretir (sabit seed ile her
seferinde aynı veri). 4 günlük oran geçmişini 600 kat hızla, yaklaşık 10 dakikada Kafka'ya
basar. Maçların yaklaşık beşte birine "haber şoku" eklenmiştir, böylece panelde gerçekçi
uyarılar görürsün.

### Canlı mod

```bash
docker compose --profile live up --build
```

Nesine'nin maç öncesi bültenini `POLL_SECONDS` aralıkla (varsayılan 120 sn, en az 60) çeker.
Sadece değişen oranları Kafka'ya gönderir. Siteyi yormamak için aralığı düşürme.

### Kendi arşivini oynatmak

Replay, `odds/YYYY/MM/DD/HHMM.parquet` ve `events/YYYY/MM/DD/HHMM.parquet` düzenindeki her
arşivi okur. Arşivi `data/` altına koyup şunu çalıştır:

```bash
docker compose --profile replay run --rm replay python -m vs_producer.replay --src /data/<arsiv-klasoru> --speed 3600
```

> Windows'ta **Git Bash** kullanıyorsan komutun başına `MSYS_NO_PATHCONV=1` ekle. Yoksa Git Bash
> `/data/...` yolunu Windows yoluna çevirir ve replay boş bir klasör okur. PowerShell ve cmd'de
> bu sorun yok.

Önceki veriyle karışmasın diye oynatmadan önce `docker compose --profile replay down -v` ile
veritabanını, Kafka'yı ve Spark checkpoint'lerini sıfırlayabilirsin.

## Testler

Spark mantığı saf bir pandas fonksiyonu olarak ayrıldığı için (`spark/jobs/movement.py`)
testler Docker, Kafka ya da Java olmadan çalışır:

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt   # Linux/macOS: .venv/bin/pip
.venv/Scripts/python -m pytest -q
```

## Yapılandırma (`.env`)

| Değişken | Varsayılan | Açıklama |
|---|---|---|
| `MARKETS` | `1,12` | İzlenen Nesine pazar tipleri (1 = MS 1X2, 12 = 2,5 Alt/Üst) |
| `POLL_SECONDS` | `120` | Canlı modda iki çekim arası süre |
| `REPLAY_SPEED` | `600` | Replay hızı (gerçek zamanın kaç katı) |
| `ALERT_STEP_PP` | `5` | Tek seferde en az bu kadar **olasılık puanı** değişim → `step` uyarısı |
| `ALERT_DRIFT_PP` | `8` | Açılıştan bu yana en az bu kadar puan sapma → `drift` uyarısı (seçenek başına bir kez) |
| `LEAGUES` | boş (hepsi) | İzlenecek ligler, Nesine'deki tam adlarıyla, `\|` ile ayrılmış |

### Uyarılar neden olasılık puanıyla ölçülüyor?

Oranın yüzde değişimi yanıltıcıdır. 15,00'lik bir oranın 17,00'ye çıkması %13 değişimdir ama
ima edilen olasılık (100 / oran) sadece 6,7'den 5,9'a iner, yani 1 puan bile oynamaz. Buna karşılık
1,35'ten 1,55'e çıkan bir favori %15 değişmiştir, ama olasılığı 74'ten 64,5'e iner: yaklaşık 10 puan.

Gerçek bir aylık arşivde yüzde eşikleriyle (%8 / %15) 18 bin uyarı çıktı, çoğu alt liglerdeki ve
yüksek oranlardaki gürültüydü. Olasılık puanı eşikleri (5 / 8) ve 6 büyük lig filtresiyle uyarılar
gerçekten piyasanın fikrinin değiştiği anlara iniyor.

## Klasörler

```
producer/      canlı poller, replay, sentetik veri üreticisi (Python, confluent-kafka)
spark/jobs/    stream_odds.py (4 streaming sorgusu), movement.py (durum mantığı), pg.py
db/init.sql    PostgreSQL şeması ve görünümler
dashboard/     Streamlit panel
kafka/         topic oluşturma betiği
tests/         pytest
data/          (git dışı) Parquet gölü ve örnek arşiv
```

## Yol haritası

- [ ] `odds.alerts` topic'ini dinleyip Telegram'a uyarı gönderen consumer
- [ ] Keskin (sharp) piyasa oranlarıyla stream-stream join → anlık beklenen değer
- [ ] Uyarılardan otomatik sosyal medya görseli
- [ ] Bronze katmanı için compaction (küçük dosya problemi)

---

Kurgusal veri dışındaki oranlar üçüncü taraf kaynaklardan gelir ve depoya eklenmez. Bu proje
bir bahis tavsiye servisi değildir, oran hareketlerini veri mühendisliği örneği olarak inceler.
