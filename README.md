<div align="center">

# VeriSantra Stream

**İddaa oranlarını gerçek zamanlı izleyen ve sert oran hareketlerini anında yakalayan veri akışı sistemi**

Kafka · PySpark Structured Streaming · Parquet veri gölü · PostgreSQL · Streamlit

![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5%20Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-tek%20komut-2496ED?logo=docker&logoColor=white)
![Testler](https://img.shields.io/badge/testler-17%20ge%C3%A7iyor-brightgreen)
![Lisans](https://img.shields.io/badge/lisans-MIT-blue)

[Ne işe yarar?](#ne-işe-yarar) · [Mimari](#mimari) · [Hızlı başlangıç](#hızlı-başlangıç) · [Nasıl çalışır?](#nasıl-çalışır) · [Gerçek veri sonuçları](#gerçek-veriyle-sonuçlar) · [Ayrıntılı rehber](docs/MIMARI.md)

![Panel](docs/images/dashboard.png)

</div>

## Ne işe yarar?

Bir bahis oranı aslında piyasanın bir tahminidir: oran 2,00 ise piyasa o sonuca yaklaşık %50
ihtimal veriyor demektir. Maç öncesinde oranlar sürekli değişir. Çoğu değişim küçüktür, ama bazen
bir oran birkaç dakika içinde sert oynar. Örneğin maça 40 dakika kala 2,10'dan 1,75'e düşer.
Bu genelde sahadan gelen bir haberin işaretidir: kadro açıklanmıştır, bir yıldız oyuncu
yedektir ya da bir sakatlık duyulmuştur.

Oranları saatte bir kontrol eden bir sistem bu anı kaçırır. **VeriSantra Stream oranları sürekli
akan bir veri olarak işler ve önemli bir hareket olduğu anda yakalar.**

**Kısaca ne yapıyor?**

- 📡 İddaa (Nesine) maç öncesi bültenini sürekli izler.
- 🧠 Her bahis seçeneğinin açılış oranını ve bütün değişimlerini hafızasında tutar.
- 🚨 Piyasanın bir sonuca bakışı ciddi şekilde değiştiğinde **uyarı** üretir. Örneğin favorinin
  kazanma ihtimali maça yarım saat kala 10 puan düşerse.
- 📊 Sonuçları canlı bir panelde gösterir. Her maçın oran geçmişini grafikle sunar.
- 🗄️ Bütün geçmişi analiz için bir veri gölünde (Parquet) ve bir veritabanında (PostgreSQL) saklar.

**Kimin işine yarar?**

- **Maç analizi yapan içerik üreticileri:** "Maça 30 dakika kala oran çöktü" gibi anları
  kaçırmadan yakalamak ve içerik haline getirmek için.
- **Tahmin modeli geliştirenler:** Piyasanın hangi bilgiye ne zaman tepki verdiğini görmek ve
  modelini oran hareketleriyle kıyaslamak için.
- **Veri mühendisliği öğrenenler:** Kafka, Spark Structured Streaming, Parquet ve PostgreSQL'in
  gerçek bir problem üzerinde birlikte nasıl çalıştığını görmek için uçtan uca, çalışan bir örnek.

> Bu proje bir bahis tavsiye servisi değildir. Oran hareketlerini veri olarak inceler.

## Öne çıkan özellikler

- **Durum tutan (stateful) akış işleme:** Her bahis seçeneği için `applyInPandasWithState`,
  RocksDB state store ve event-time timeout.
- **Kafka ile birbirine bağlanan iki aşama:** Değişim tespiti ve pencereli analiz birbirinden
  bağımsız ölçeklenir ve yeniden başlatılabilir.
- **Watermark'lı event-time pencereler:** 15 dakikalık piyasa hareketliliği özetleri.
- **Medallion veri gölü:** Bronze, silver ve gold katmanları, gün ve pazara göre bölümlenmiş Parquet.
- **Idempotent yazım:** Bütün PostgreSQL yazımları upsert ya da `ON CONFLICT DO NOTHING`. Spark
  bir micro-batch'i yeniden çalıştırsa bile kayıt çiftlenmez.
- **Gürültüye karşı akıllı uyarılar:** Olasılık puanı, lig filtresi ve askıya alınan bahislerin
  ayıklanması ([tasarım kararları](#tasarım-kararları)).
- **Tek komutla her yerde çalışır:** Sentetik veri üreticisi sayesinde demo için API anahtarı,
  hesap ya da veri çekme gerekmez.
- **Spark'sız test edilebilir:** Akışın asıl mantığı saf bir pandas fonksiyonu, birim testleriyle
  saniyeler içinde doğrulanıyor.

## Mimari

```mermaid
flowchart LR
    subgraph Kaynak
        L["Canlı poller<br/>Nesine bülteni"]
        R["Replay<br/>Parquet arşivi"]
    end
    subgraph Kafka["Apache Kafka (KRaft)"]
        T1[("odds.raw")]
        T2[("events.raw<br/>compacted")]
        T3[("odds.changes")]
        T4[("odds.alerts")]
    end
    subgraph Spark["Spark Structured Streaming"]
        Q1["bronze<br/>ham kayıt"]
        Q2["movements<br/>durum tutan değişim tespiti"]
        Q3["activity<br/>15 dk pencere + watermark"]
        Q4["events<br/>upsert"]
    end
    subgraph Depolama
        P[("Parquet gölü<br/>bronze / silver / gold")]
        DB[("PostgreSQL<br/>serving katmanı")]
    end
    L --> T1 & T2
    R --> T1 & T2
    T1 --> Q1 --> P
    T1 --> Q2
    Q2 --> T3 & T4
    Q2 --> P & DB
    T3 --> Q3 --> P & DB
    T2 --> Q4 --> DB
    DB --> D["Streamlit panel"]
    T4 -.-> X["sonraki tüketiciler<br/>(Telegram, içerik üretici)"]
```

| Bileşen | Görevi | Öne çıkan kavramlar |
|---|---|---|
| **Producer** (Python, confluent-kafka) | Bülteni çeker (canlı) ya da bir Parquet arşivini zaman sırasıyla oynatır (replay). Sadece değişen oranları gönderir | idempotent producer, anahtarlı mesaj, zstd sıkıştırma |
| **Kafka** | 4 topic. `maç:pazar:seçenek` anahtarı bir seçeneğin geçmişini tek partition'da ve sırayla tutar. `events.raw` compacted | partitioning, sıralama garantisi, compaction, retention |
| **Spark: movements** | Her seçenek için `(açılış, son, değişim sayısı, drift uyarısı)` durumunu tutar, her değişimde satır üretir, uyarıları işaretler | `applyInPandasWithState`, RocksDB, `EventTimeTimeout`, checkpoint |
| **Spark: activity** | `odds.changes`'i geri okuyup pazar başına 15 dakikalık pencereler hesaplar | tumbling window, watermark, append mode |
| **Parquet gölü** | `bronze/odds` ham veri, `silver/odds_changes` değişimler, `gold/market_activity` özetler | medallion mimarisi, partition pruning |
| **PostgreSQL** | `events`, `odds_latest`, `odds_movements`, `alerts`, `market_activity` ve görünümler | serving katmanı, upsert, idempotency |
| **Panel** (Streamlit) | Son uyarılar, en çok oynayan oranlar, piyasa hareketliliği, maç bazlı oran geçmişi. Kendini yeniler | |

## Hızlı başlangıç

Gereken tek şey [Docker Desktop](https://www.docker.com/products/docker-desktop/) (yaklaşık 4 GB boş RAM).

```bash
git clone https://github.com/BerkeKeklicek/verisantra-stream.git
cd verisantra-stream
docker compose --profile replay up --build
```

İlk derleme birkaç dakika sürer, çünkü Spark imajı Java'yı ve Kafka bağlantı paketini indirir.

| Servis | Adres |
|---|---|
| Panel | http://localhost:8501 |
| Spark arayüzü (Structured Streaming sekmesi) | http://localhost:4040 |
| PostgreSQL | `localhost:5432` · kullanıcı / şifre / veritabanı: `verisantra` |
| Kafka (bilgisayardan erişim) | `localhost:29092` |

`replay` profili kurgusal 3 lig ve 45 maçlık sentetik bir arşiv üretir (sabit seed ile her
seferinde aynı veri). 4 günlük oran geçmişini 600 kat hızla, yaklaşık 10 dakikada Kafka'ya basar.
Maçların yaklaşık beşte birine yapay bir "haber şoku" eklenmiştir, böylece uyarılar gerçek bir
maç gününde olduğu gibi ortaya çıkar.

Durdurmak için `docker compose --profile replay down`. Kafka'yı, PostgreSQL'i ve checkpoint'leri
de sıfırlamak için komutun sonuna `-v` ekle.

### Çalışma modları

| Mod | Komut | Veri kaynağı |
|---|---|---|
| Demo | `docker compose --profile replay up` | Başlangıçta üretilen sentetik arşiv |
| Canlı | `docker compose --profile live up` | Gerçek maç öncesi bülten, `POLL_SECONDS` aralıkla (varsayılan 120 sn, en az 60 sn) |
| Kendi arşivin | `docker compose --profile replay run --rm replay python -m vs_producer.replay --src /data/<klasör> --speed 3600` | `odds/YYYY/MM/DD/HHMM.parquet` + `events/...` düzenindeki her arşiv |

> Windows'ta **Git Bash** kullanıyorsan konteyner yolu içeren komutların başına
> `MSYS_NO_PATHCONV=1` ekle. Yoksa Git Bash `/data/...` yolunu Windows yoluna çevirir.
> PowerShell ve cmd'de bu sorun yok.

## Nasıl çalışır?

1. **Veri alımı.** Producer bülteni düz satırlara çevirir: her maç için bir `events.raw` mesajı,
   izlenen pazarlardaki (varsayılan: MS 1X2 ve 2,5 Alt/Üst) her seçenek için bir `odds.raw`
   mesajı. Sadece önceki çekimden beri değişen oranlar gönderilir.
2. **Bronze.** Bir Spark sorgusu her ham kaydı güne göre bölümlenmiş olarak `lake/bronze/odds`'a yazar.
3. **Hareket tespiti.** Akış `(maç, pazar, seçenek)` üçlüsüne göre gruplanır. Spark her grup için
   yeni satırları ve önceki micro-batch'lerden kalan hafızayı bir Python fonksiyonuna verir.
   Fonksiyon her gerçek oran değişimi için (ve açılış oranı için) bir satır üretir ve şunları
   işaretler:
   - `step`: tek seferde en az **5 olasılık puanı** değişim
   - `drift`: açılış oranından en az **8 puan** uzaklaşma (her seçenek için bir kez)

   3 gün (event time) boyunca güncellenmeyen hafıza, timeout ile silinir.
4. **Dağıtım.** Her micro-batch `lake/silver/odds_changes`'e yazılır, PostgreSQL'e upsert edilir
   ve `odds.changes` ile `odds.alerts` topic'lerine gönderilir.
5. **Özetleme.** İkinci bir sorgu `odds.changes`'i okur ve pazar başına 15 dakikalık event-time
   pencereleri hesaplar: değişim sayısı, maç sayısı, ortalama hareket, düşen ve yükselen oranlar.
   Kesinleşen pencereler `lake/gold/market_activity`'ye ve PostgreSQL'e yazılır.
6. **Sunum.** Panel birkaç saniyede bir PostgreSQL görünümlerini (`v_alerts`, `v_movers`) sorgular.

![Bir maçın oran geçmişi](docs/images/match-history.png)

*Sentetik demo: maça iki saat kala yapay bir haber şoku ev sahibi ve deplasman oranlarını yer
değiştiriyor. İki seçenek de aynı micro-batch'te `step` ve `drift` uyarısı veriyor.*

## Tasarım kararları

**Uyarılar oranın yüzdesiyle değil, olasılık puanıyla ölçülür.** 15,00'lik bir oranın 17,00'ye
çıkması %13 değişimdir ama ima edilen olasılık (100 / oran) 1 puan bile oynamaz. 1,35'ten 1,55'e
çıkan bir favori ise %15 değişmiştir ama olasılığı yaklaşık 10 puan düşer. Olasılık puanı,
hareketleri piyasanın fikrinin gerçekten ne kadar değiştiğine göre sıralar.

**İki aşama Kafka ile bağlanır.** `movements` aşaması `odds.changes`'e yazar, `activity` aşaması
oradan okur. Her aşamanın kendi checkpoint'i var. Biri yeniden başlatılabilir ya da değiştirilebilir,
diğer programlar da aynı topic'i dinleyebilir.

**Yazımlar idempotent.** `foreachBatch`, bir hatadan sonra aynı micro-batch'i yeniden
çalıştırabilir. Her PostgreSQL komutu upsert ya da `ON CONFLICT DO NOTHING`. `odds_latest` sadece
daha yeni satırları kabul eder.

**Mantık saf, Spark sadece ince bir kabuk.** `spark/jobs/movement.py` Spark'a bağımlı değil. Asıl
davranış Java, Kafka ya da Docker olmadan, saniyeler içinde birim testleriyle doğrulanıyor.

**Askıya alınan bahisler.** Nesine bir bahsi askıya alınca oranı 1,00 gösterir. Bu bir fiyat
değildir, bu satırlar atlanır ve hafızayı değiştirmez.

**Replay gerçek zamanı korur.** Arşivdeki zaman damgaları değiştirilmez. Pencereler ve
watermark'lar orijinal gündeki gibi davranır, sadece daha hızlı.

## Gerçek veriyle sonuçlar

Sistem bir aylık (10 Kasım - 11 Aralık 2026) gerçek bülten snapshot'larıyla çalıştırıldı:
yaklaşık 8.000 maç ve izlenen pazarlarda 200.000 oran satırı. Ham veri bu repoda yer almıyor.

| Ayar | Maç | Oran değişimi | Uyarı |
|---|---:|---:|---:|
| Bütün ligler, yüzde eşiği (%8 / %15) | 7.987 | 160.328 | 18.072 |
| 6 büyük lig, olasılık puanı (5 / 8), askı oranları hariç | 240 | 14.224 | **71** |

Ayın en güçlü uyarısı, maça 30 dakika kala bir Bundesliga maçında geldi: ev sahibinin oranı
1,35'ten 1,55'e çıktı (−9,6 puan), gol pazarı da aynı anda aynı yöne oynadı. Bu, son dakika
kadro haberinin tipik izidir.

## Yapılandırma

Varsayılanları değiştirmek için `.env.example` dosyasını `.env` olarak kopyala. Gizli bilgi gerekmez.

| Değişken | Varsayılan | Açıklama |
|---|---|---|
| `MARKETS` | `1,12` | İzlenen pazar tipleri (1 = MS 1X2, 12 = 2,5 Alt/Üst) |
| `LEAGUES` | boş (hepsi) | İzlenecek ligler, Nesine'deki tam adlarıyla, `\|` ile ayrılmış |
| `ALERT_STEP_PP` | `5` | `step` uyarısı için tek seferlik değişim (olasılık puanı) |
| `ALERT_DRIFT_PP` | `8` | `drift` uyarısı için açılıştan uzaklık (olasılık puanı) |
| `POLL_SECONDS` | `120` | Canlı modda iki çekim arası süre (en az 60) |
| `REPLAY_SPEED` | `600` | Replay hızı (gerçek zamanın kaç katı) |

## Proje yapısı

```
verisantra-stream/
├── docker-compose.yml      Kafka, PostgreSQL, Spark, panel, producer'lar
├── kafka/                  topic oluşturma betiği
├── producer/vs_producer/
│   ├── live.py             canlı poller
│   ├── replay.py           arşiv oynatıcı
│   ├── sample.py           sentetik arşiv üreticisi
│   ├── nesine.py           bülten ayrıştırma
│   ├── archive.py          Parquet snapshot düzeni
│   └── config.py           ayarlar, lig filtresi
├── spark/jobs/
│   ├── stream_odds.py      dört streaming sorgusu
│   ├── movement.py         seçenek başına durum mantığı (saf pandas)
│   └── pg.py               idempotent PostgreSQL yazımları
├── db/init.sql             serving katmanı şeması ve görünümler
├── dashboard/app.py        Streamlit panel
├── tests/                  pytest testleri
└── docs/                   ayrıntılı mimari rehberi ve görseller
```

## Testler

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements-dev.txt      # Linux/macOS: .venv/bin/pip
.venv/Scripts/python -m pytest -q
```

Testler bülten ayrıştırmayı, değişim filtresini, lig filtresini, sentetik veri üreticisini ve
durum mantığını kapsıyor: açılış oranı, step ve drift uyarıları, yüksek oranlar, askıya alınan
bahisler, geç gelen veri ve micro-batch'ler arasında taşınan hafıza.

## Yol haritası

- [ ] `odds.alerts` topic'ini dinleyip Telegram'a uyarı gönderen consumer
- [ ] Keskin (sharp) piyasa oranlarıyla stream-stream join: anlık beklenen değer
- [ ] Bronze ve silver katmanlarındaki küçük dosya problemi için compaction işi
- [ ] Uyarılardan otomatik sosyal medya görseli

## Ayrıntılı rehber

Projeyi hiç bilmeyen biri için baştan sona yazılmış anlatım, bütün kavramlar ve bir oranın
sistemdeki yolculuğu için: **[docs/MIMARI.md](docs/MIMARI.md)**

## Lisans

[MIT](LICENSE)

---

Bu proje bir veri mühendisliği çalışmasıdır, bahis tavsiyesi vermez. Gerçek bahis verisi
dağıtılmaz: repoda sadece kod ve sentetik veri üreticisi bulunur.
