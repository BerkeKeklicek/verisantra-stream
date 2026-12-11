# VeriSantra Stream: Projeyi Baştan Anlatan Rehber

Bu doküman, projeyi hiç bilmeyen birinin baştan sona ne yapıldığını, neden böyle yapıldığını ve
her parçanın nasıl çalıştığını anlaması için yazıldı. Kod bilmeden de okunabilir. Teknik
ayrıntılar her bölümün sonunda.

---

## 1. Tek cümleyle proje

**İddaa'daki maç öncesi oranları canlı izleyen, oranlar sert oynadığında bunu anında fark eden
ve sonuçları hem bir veri gölüne hem bir veritabanına hem de canlı bir panele yazan bir veri
akışı sistemi.**

## 2. Problem: neden böyle bir şeye ihtiyaç var?

Bir bahis oranı aslında piyasanın bir olasılık tahminidir. Oran 2,00 ise piyasa o sonuca kabaca
%50 ihtimal veriyor demektir (100 / 2,00 = 50).

Oranlar maç öncesinde sürekli değişir. Çoğu değişim küçüktür, ama bazen bir oran birkaç saat
hatta birkaç dakika içinde sert oynar. Örneğin maça 30 dakika kala ev sahibinin oranı 1,35'ten
1,55'e çıkar. Bu genellikle sahadan bir haber demektir: kadro açıklanmıştır, bir yıldız
oyuncu yedektir, bir sakatlık duyulmuştur.

VeriSantra'nın mevcut sistemi oranları **3 saatte bir** fotoğraflıyordu (snapshot). Bu,
geçmişi saklamak için yeterli, ama "şu an ne oluyor?" sorusuna cevap veremez. Maçtan 40 dakika
önceki bir çöküşü 3 saat sonra görürsün, iş işten geçmiş olur.

Bu projenin çözdüğü şey: **oranları sürekli akan bir veri olarak işlemek ve önemli hareketi
olduğu anda yakalamak.** Buna *stream processing* (akış işleme) denir.

## 3. Batch ve stream farkı

| | Batch (toplu) işleme | Stream (akış) işleme |
|---|---|---|
| Benzetme | Akşam günün bütün faturalarını tek seferde hesaplamak | Her fatura gelir gelmez işlemek |
| Veri | Belli aralıklarla, yığın halinde | Sürekli, olay olay |
| Gecikme | Saatler | Saniyeler |
| Eski sistem | Her sabah bülten, 3 saatte bir arşiv | |
| Bu proje | | Oran değişir değişmez işlenir |

Bu proje eski sistemin yerine geçmez, onun **yanında** duran ayrı bir sistemdir. Eski projeye
hiçbir şey yazılmadı; sadece Nesine veri formatını anlamak için okundu.

## 4. Büyük resim: veri nereden nereye gidiyor?

```mermaid
flowchart LR
    A["1. Kaynak<br/>Nesine bülteni<br/>veya arşiv"] --> B["2. Producer<br/>(Python)"]
    B --> C["3. Kafka<br/>(mesaj kuyruğu)"]
    C --> D["4. Spark<br/>(akış işleme)"]
    D --> E["5a. Parquet<br/>(veri gölü)"]
    D --> F["5b. PostgreSQL<br/>(veritabanı)"]
    F --> G["6. Panel<br/>(Streamlit)"]
```

Bir benzetmeyle:

- **Producer** bir muhabir gibi: sürekli sahaya gidip (Nesine'ye) "oranlar ne durumda?" diye bakar
  ve değişen her şeyi haber merkezine iletir.
- **Kafka** haber merkezinin posta odası: gelen her haberi sırasıyla saklar ve isteyen her
  departmana dağıtır. Bir departman tatildeyse haberler kaybolmaz, döndüğünde kaldığı yerden okur.
- **Spark** analiz masası: haberleri okur, her bahis seçeneği için "açılışta neydi, en son
  neydi, kaç kez değişti" bilgisini aklında tutar ve olağandışı bir hareket görünce alarm verir.
- **Parquet veri gölü** arşiv: her şeyin kalıcı ve sıkıştırılmış kaydı. Aylar sonra geriye dönüp
  analiz yapmak için.
- **PostgreSQL** vitrin: panelin anında sorgulayabileceği, düzenli ve güncel tablolar.
- **Panel** ekran: insanın baktığı yer.

## 5. Parçalar tek tek

### 5.1 Producer: veriyi içeri alan kısım

Üç modu var:

| Mod | Ne yapar | Ne zaman kullanılır |
|---|---|---|
| **Canlı** (`live.py`) | Nesine'nin maç öncesi bültenini 2 dakikada bir indirir | Gerçek zamanlı izleme |
| **Replay** (`replay.py`) | Eski bir Parquet arşivini, zaman sırasına göre ve hızlandırarak Kafka'ya basar | Geliştirme, test, sunum |
| **Örnek veri** (`sample.py`) | Kurgusal lig ve takımlarla gerçekçi bir oran arşivi üretir | Repoyu indiren herkesin demoyu çalıştırabilmesi için |

**Bülten nasıl işleniyor?** Nesine bülteni büyük bir JSON dosyasıdır: binlerce maç, her maçta
onlarca bahis pazarı, her pazarda birkaç seçenek. Producer bunu düz satırlara çevirir:

```
maç bilgisi  → events.raw  : {event_id, takımlar, lig, başlama saati}
oran bilgisi → odds.raw    : {event_id, market_id, outcome_no, oran, zaman}
```

Sadece izlenen pazarlar alınır (varsayılan: MS 1X2 ve 2,5 Alt/Üst) ve sadece **değişen** oranlar
gönderilir. Bülten her çekimde aynı olsa da Kafka'ya gereksiz yük binmez.

**Neden replay modu bu kadar önemli?** Canlı maç her zaman yok. Replay ile aylarca birikmiş
veriyi 10 dakikada "canlıymış gibi" oynatabilirsin. Spark verinin geçmişten mi yoksa şu andan mı
geldiğini umursamaz, çünkü verideki zaman damgasına bakar (*event time*).

**Neden sentetik veri?** Repo public. Gerçek takımlara uydurma oranlar koymak yanıltıcı olurdu,
gerçek bahis verisini paylaşmak da doğru olmazdı. Kurgusal veri hem güvenli hem tekrarlanabilir:
aynı "seed" ile her seferinde birebir aynı veri üretilir. İçine bilerek "haber şokları"
yerleştirildi, maçların yaklaşık beşte birinde oran birden sert oynar.

### 5.2 Kafka: mesaj kuyruğu

Kafka, verinin bir sistemden diğerine güvenle aktığı bir **günlük defteri** (log) gibidir.
Yazan taraf (producer) deftere satır ekler. Okuyan taraf (consumer) defteri kendi hızında okur ve
nerede kaldığını hatırlar.

**Topic:** Defterin konusu. Bu projede 4 tane var:

| Topic | İçerik | Kim yazar | Kim okur |
|---|---|---|---|
| `odds.raw` | Ham oran satırları | Producer | Spark (bronze, movements) |
| `events.raw` | Maç bilgileri | Producer | Spark (events) |
| `odds.changes` | Tespit edilen oran değişimleri | Spark (movements) | Spark (activity) |
| `odds.alerts` | Uyarılar | Spark (movements) | İleride Telegram botu, içerik üretici |

**Partition ve anahtar:** Bir topic, paralel okunabilsin diye parçalara (partition) bölünür.
Her mesajın bir anahtarı var: `maç:pazar:seçenek` (örneğin `3000001:300000101:1`). Kafka aynı
anahtarlı mesajları hep aynı partition'a koyar. Böylece bir seçeneğin oran geçmişi **her zaman
doğru sırayla** okunur. Bu, "önceki oran neydi?" sorusunun doğru cevaplanması için şart.

**Log compaction:** `events.raw` topic'inde Kafka her maç için sadece son kaydı tutar. Bir maçın
saati değişirse eskisi silinir. Maç bilgisi bir "son durum" bilgisi olduğu için bu yeterli.

**KRaft:** Kafka eskiden yanında Zookeeper adlı ayrı bir yönetim servisi isterdi. Yeni sürümler
bunu kendi içinde (KRaft modu) yapıyor. Bu projede de Zookeeper yok, kurulum daha sade.

### 5.3 Spark Structured Streaming: işin beyni

Spark büyük veriyi paralel işleyen bir motor. *Structured Streaming* ise Spark'ın akış işleme
kısmı: sürekli gelen veriyi küçük paketler halinde (**micro-batch**, bu projede 10 saniyede bir)
işler, ama kod yazarken sanki tek bir tabloyla çalışıyormuşsun gibi yazarsın.

Projede tek bir Spark uygulaması içinde **dört sorgu** aynı anda çalışıyor:

#### (a) bronze: ham kayıt
`odds.raw`'daki her satırı hiç dokunmadan Parquet'e yazar. Amaç: bir şey ters giderse ham veriden
her şeyi yeniden üretebilmek.

#### (b) movements: oran hareketlerini tespit eden kalp
Projenin en önemli parçası. Spark akışı `(maç, pazar, seçenek)` üçlüsüne göre gruplar. Her grup
için hafızasında (**state**) şunları tutar:

```
açılış oranı | son oran | son zaman | kaç kez değişti | drift uyarısı verildi mi?
```

Yeni bir oran gelince:
1. Oran öncekiyle aynıysa yok sayar.
2. 1,00 ise yok sayar (Nesine askıya alınan bahisleri 1,00 gösterir, bu bir fiyat değildir).
3. Farklıysa bir "değişim" satırı üretir ve hafızayı günceller.
4. Değişim büyükse **uyarı** işareti koyar.

**Uyarı kuralı: olasılık puanı.** Oranın kendisine değil, ima ettiği olasılığa bakılır:

```
olasılık puanı = 100 / oran
```

| Örnek | Oran değişimi | Olasılık değişimi | Uyarı? |
|---|---|---|---|
| Sürpriz sonuç: 15,00 → 17,00 | %13 | 6,7 → 5,9 = **0,8 puan** | Hayır |
| Favori: 1,35 → 1,55 | %15 | 74,1 → 64,5 = **9,6 puan** | Evet |

İki tür uyarı var:
- **step:** Tek seferde en az **5 puan** değişim ("şimdi bir şey oldu").
- **drift:** Açılış oranından toplamda en az **8 puan** uzaklaşma ("yavaş yavaş ama ciddi
  kaydı"). Her seçenek için bir kez verilir.

**Hafıza nerede tutuluyor?** Spark state'i **RocksDB** adlı gömülü bir veritabanında saklar ve
düzenli olarak diske **checkpoint** alır. Sistem çökse bile yeniden başladığında hafıza ve Kafka'da
nerede kaldığı geri yüklenir. 3 gün boyunca güncellenmeyen seçeneklerin hafızası otomatik silinir
(*event-time timeout*). Maç bitti, artık tutmaya gerek yok.

**Watermark:** Akışta veriler bazen geç gelir. Watermark Spark'a "1 saatten daha geç gelen veriyi
artık bekleme" der. Böylece Spark sonsuza kadar eski veriyi beklemez ve hafızayı temizleyebilir.

Teknik olarak bu mantık `applyInPandasWithState` ile yazıldı: Spark her grubun yeni satırlarını ve
eski hafızasını bir Python fonksiyonuna verir. Asıl mantık `spark/jobs/movement.py` dosyasında,
**Spark'tan bağımsız** bir pandas fonksiyonu. Bu sayede Spark kurmadan saniyeler içinde test
edilebiliyor.

Her micro-batch'in sonucu dört yere gider: Parquet (silver), PostgreSQL, `odds.changes` topic'i ve
`odds.alerts` topic'i.

#### (c) activity: piyasa hareketliliği
`odds.changes` topic'ini **tekrar Kafka'dan okur**. Yani iki Spark aşaması Kafka üzerinden
konuşuyor. Bunun faydası: aşamalardan biri yeniden başlatılsa diğeri etkilenmez, ileride başka
programlar da aynı değişim akışını dinleyebilir.

Değişimleri **15 dakikalık pencerelere** böler. Her pencere ve her pazar için şunları hesaplar:
kaç oran değişti, kaç maçta değişti, ortalama değişim ne kadar, kaçı düştü, kaçı yükseldi. Bir
pencere watermark geçince "kesinleşir" ve yazılır (*append mode*).

#### (d) events: maç bilgileri
`events.raw`'ı okur, maç bilgilerini PostgreSQL'e yazar ya da günceller (upsert).

### 5.4 Parquet veri gölü: medallion mimarisi

Parquet, sütun bazlı ve sıkıştırılmış bir dosya formatı. "Sadece oran sütununu oku" dediğinde
diğer sütunlara hiç dokunmaz, bu yüzden analiz sorguları çok hızlıdır.

Veri gölü üç katmanlı (**medallion** mimarisi):

```
data/lake/
├── bronze/odds/dt=2026-11-21/...            ham veri, olduğu gibi
├── bronze/events/dt=.../...
├── silver/odds_changes/dt=.../mtid=1/...    temizlenmiş: sadece gerçek değişimler
└── gold/market_activity/dt=.../...          özet: 15 dk'lık pencereler
```

`dt=` ve `mtid=` klasörleri **partitioning** demek. "Sadece 21 Kasım'ın 1X2 verisini getir"
dediğinde Spark diğer klasörleri hiç açmaz (*partition pruning*).

### 5.5 PostgreSQL: serving katmanı

Panelin anında cevap alabilmesi için güncel ve düzenli tablolar:

| Tablo | İçerik |
|---|---|
| `events` | Maçlar: takımlar, lig, başlama saati |
| `odds_latest` | Her seçeneğin açılış ve son oranı (seçenek başına tek satır) |
| `odds_movements` | Açılış oranı ve bütün değişimler: grafikler buradan çizilir |
| `alerts` | Uyarılar |
| `market_activity` | 15 dakikalık hareketlilik pencereleri |
| `v_alerts`, `v_movers` | Uyarıları ve hareketleri takım isimleriyle birleştiren görünümler |

**Idempotency (tekrarlanabilirlik):** Spark bir hata sonrası aynı micro-batch'i ikinci kez
çalıştırabilir. Her yazım ya *upsert* (varsa güncelle, yoksa ekle) ya da *ON CONFLICT DO NOTHING*
(zaten varsa ekleme). Böylece aynı veri iki kez işlense bile tabloda çift kayıt oluşmaz.

### 5.6 Panel: Streamlit

`http://localhost:8501` adresinde, 10 saniyede bir kendini yeniler:
- Üstte özet: veri saati, maç sayısı, oran değişimi, uyarı sayısı
- Son uyarılar tablosu
- Açılıştan beri en çok oynayan oranlar
- Piyasa hareketliliği grafiği
- Seçilen maçın oran geçmişi grafiği

![Panel](images/dashboard.png)

![Maç oran geçmişi](images/match-history.png)

### 5.7 Docker Compose: hepsini birden çalıştırmak

Kafka, PostgreSQL, Spark (Java dahil), producer ve panel ayrı ayrı kurulması zahmetli
programlar. Docker her birini kendi kutusunda (**konteyner**) çalıştırır, `docker-compose.yml` de
bu kutuları birbirine bağlar. Sonuç: tek komutla bütün sistem ayağa kalkar ve her bilgisayarda
aynı şekilde çalışır.

Başlama sırası da tanımlı: önce Kafka ve PostgreSQL açılır ve sağlıklı olduğu kontrol edilir,
sonra topic'ler oluşturulur, en son Spark ve producer başlar.

## 6. Bir oranın yolculuğu: baştan sona örnek

Leipzig - Mainz maçı, ev sahibi kazanır (MS 1) seçeneği:

1. **Açılış:** Bülten ilk kez 1,33 gösteriyor. Producer `odds.raw`'a yazıyor. Spark hafızaya
   "açılış 1,33" diye not ediyor, PostgreSQL'e açılış satırı düşüyor.
2. **Saatler boyunca küçük oynamalar:** 1,33 → 1,34 → 1,35. Her biri bir değişim satırı, ama
   1 puandan küçük, uyarı yok.
3. **Maça 30 dakika kala:** Oran 1,35'ten 1,55'e fırlıyor.
   - Olasılık 74,1'den 64,5'e iniyor, yani −9,6 puan.
   - 5 puandan büyük → **step** uyarısı.
   - Açılıştan uzaklık −10,7 puan, 8'den büyük → **drift** uyarısı.
4. Aynı micro-batch'te Mainz'ın oranı düşüyor, 2,5 Alt da 2,72'den 2,31'e iniyor. Üç pazar aynı
   anda aynı hikâyeyi anlatıyor: muhtemelen kadro haberi.
5. Uyarı saniyeler içinde PostgreSQL'e ve `odds.alerts` topic'ine düşüyor, panelde görünüyor.

## 7. Gerçek veriyle sonuçlar

Sistem, VeriSantra'nın bir aylık gerçek oran arşiviyle (10 Kasım - 11 Aralık 2026) test edildi.
Bu veri bilgisayarda yerel olarak kaldı, repoya konmadı.

| Ayar | Maç | Oran değişimi | Uyarı |
|---|---:|---:|---:|
| İlk sürüm: bütün ligler, yüzde eşiği (%8 / %15) | 7.987 | 160.328 | 18.072 |
| Son sürüm: 6 büyük lig, olasılık puanı (5 / 8), askı oranları hariç | 240 | 14.224 | **71** |

İlk sürümde uyarıların çoğu gürültüydü. Üç sebebi vardı ve her biri düzeltildi:

1. **Alt ligler:** U21 kupaları, alt ligler gibi az takip edilen ligler sürekli oynuyordu. Çözüm:
   `LEAGUES` ayarıyla lig filtresi.
2. **Yüksek oranlar:** 15,00 → 17,00 yüzde olarak büyük ama anlam olarak önemsiz. Çözüm:
   olasılık puanı.
3. **Askıya alınan bahisler:** 1,00 oranı sahte uyarılar üretiyordu. İlk başta "garip bir vaka"
   gibi görünen Galatasaray - Samsunspor hareketi aslında buydu. Çözüm: 1,00 yok sayılıyor.

Sonuç: altı lig için ayda 71, yani günde ortalama 2-3 anlamlı uyarı.

## 8. Geliştirirken karşılaşılan sorunlar

| Sorun | Sebep | Çözüm |
|---|---|---|
| `docker compose` hiçbir şey yazmadan donuyordu | Windows'ta "Sanal Makine Platformu" kapalıydı, WSL2 ve Docker motoru başlamıyordu | `wsl --install --no-distribution` ve yeniden başlatma |
| Replay "0 satır" gönderdi | Git Bash, `/data/archive` yolunu Windows yoluna çeviriyordu | Komutun başına `MSYS_NO_PATHCONV=1` (README'ye not edildi) |
| Lig filtresi ilk snapshot'larda hiç maç geçirmedi | Hata değildi: 10-11 Kasım milli maç arasıydı, 6 ligde maç yoktu | Beklemek yeterliydi |
| 18 bin uyarı | Yukarıdaki üç gürültü kaynağı | Olasılık puanı, lig filtresi, askı oranı kuralı |

## 9. Dersle bağlantısı (Büyük Veri Analitiği)

| Ders konusu | Projede nerede |
|---|---|
| Mesaj kuyrukları, publish/subscribe | Kafka topic'leri, producer ve consumer'lar |
| Partitioning, sıralama garantisi | `maç:pazar:seçenek` anahtarı |
| Log compaction, retention | `events.raw` compacted, diğerleri 3-7 gün saklanıyor |
| Stream processing, micro-batch | Spark Structured Streaming, 10 sn trigger |
| Stateful processing | `applyInPandasWithState`, RocksDB state store |
| Event time, watermark, geç veri | 1 saat ve 30 dk watermark, event-time timeout |
| Pencereleme (windowing) | 15 dakikalık tumbling window |
| Fault tolerance | Checkpoint, Kafka offset'leri, idempotent yazım |
| Sütunsal depolama | Parquet, zstd sıkıştırma |
| Veri gölü mimarisi | Bronze / silver / gold (medallion) |
| Partition pruning | `dt=` ve `mtid=` klasörleri |
| Serving layer, OLTP | PostgreSQL, upsert, görünümler |
| Konteynerleştirme | Docker Compose ile 6 servis |

## 10. Nasıl çalıştırılır?

Gereken tek şey Docker Desktop.

```bash
git clone https://github.com/BerkeKeklicek/verisantra-stream.git
cd verisantra-stream
docker compose --profile replay up --build
```

Panel: http://localhost:8501 · Spark arayüzü: http://localhost:4040

Canlı mod: `docker compose --profile live up`. Durdurmak için `docker compose --profile replay down`.
Her şeyi sıfırlamak için komutun sonuna `-v` ekle.

## 11. Sırada ne var?

- `odds.alerts` topic'ini dinleyip uyarıları **Telegram'a** gönderen küçük bir consumer
- Keskin piyasa (sharp) oranlarıyla **stream-stream join**: İddaa oranının adil değerden ne kadar
  saptığını anlık hesaplamak
- Uyarılardan **otomatik sosyal medya görseli** ("maça 30 dk kala oran çöktü" grafiği)
- Küçük Parquet dosyalarını birleştiren bir **compaction** işi

## 12. Kavramlar sözlüğü

| Terim | Anlamı |
|---|---|
| Producer | Kafka'ya veri yazan program |
| Consumer | Kafka'dan veri okuyan program |
| Topic | Kafka'daki konu bazlı mesaj kanalı |
| Partition | Topic'in paralel okunabilen parçası |
| Offset | Bir consumer'ın topic'te nerede kaldığını gösteren sıra numarası |
| Micro-batch | Spark'ın akışı işlediği küçük veri paketi |
| State | Spark'ın her grup için batch'ler arasında hatırladığı bilgi |
| Checkpoint | Spark'ın kaldığı yeri ve hafızasını diske kaydetmesi |
| Event time | Olayın gerçekten olduğu zaman (verinin işlendiği zaman değil) |
| Watermark | Geç gelen veri için bekleme sınırı |
| Window | Zamanı eşit aralıklara bölerek yapılan özet (ör. 15 dakika) |
| Upsert | Kayıt varsa güncelle, yoksa ekle |
| Idempotent | Aynı işlem iki kez yapılsa da sonuç değişmez |
| Medallion | Bronze (ham), silver (temiz), gold (özet) katmanlı veri gölü düzeni |
| Olasılık puanı | 100 / oran; piyasanın bir sonuca verdiği ihtimal (bahis kesintisi dahil) |
| Step uyarısı | Tek seferde en az 5 puanlık değişim |
| Drift uyarısı | Açılıştan toplamda en az 8 puanlık uzaklaşma |
