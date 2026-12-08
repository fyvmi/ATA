# Üye görevi: hazır C0 ile C-Struct karşılaştırması

**C0 hazırdır. Sen yalnız `bench_d_cstruct.py` dosyasını ve gerekirse D yardımcılarını yazacaksın.**
Önce `gorev_rehberi.pdf` dosyasını oku. `bench_c0_pipe.py` ve `bench_common.py` birlikte gereklidir.
Python 3.9+ standart kütüphanesi yeterlidir; pip kurulumu gerekmez.

## İlk kontrol

Terminali bu klasörde aç. Windows'ta `python`, Linux/Jetson'da `python3` kullan:

```bash
python bench_c0_pipe.py --targets 10 --scenario multi --warmup 0.5 --seconds 2 --repeats 1 --protocol 4 --output results/c0_quick.json
```

## Jetson referans ölçümü

```bash
python bench_c0_pipe.py --targets 10 --scenario multi --warmup 5 --seconds 30 --repeats 1 --protocol 4 --output results/c0_10_r1.json
```

D yazıldıktan sonra aynı seçeneklerle çalıştır. D, `--protocol` seçeneğini uyumluluk için kabul edebilir fakat pickle kullanmaz.
Dört tekrar sırası C0-D, D-C0, C0-D, D-C0 olsun. Sonuç adlarını değiştir; dosya üzerine yazma.
`--targets`: 1/10/30, `--scenario`: single/multi. Yavaş CV: `--slow-consumer cv --slow-ms 100`.

## Referansın anlamı

- `pickle_pipe` JSON yöntemi C0'dır; yeni paketi bekleme politikası yoktur.
- `bench_common.py` eski A/B kodunu da içerir. Giriş dosyası yalnız C0 yolunu seçer.
- Veri üretimi ve tüketici profilleri, eski Jetson IPC benchmark'ıyla aynıdır.
- `time.perf_counter()` saniye cinsinden üretim damgası verir; yaş raporda milisaniyedir.
- `make_estimates`, `distribution`, `pause_until`, `PROFILES` D tarafından import edilebilir.
- CPU bütün worker'ları ve alıcı thread'lerini içerir; ana test yöneticisi hariç. %100 bir çekirdektir.
- `read_cost_ms` C0'da arka plan loads maliyetini içermez; bu maliyet toplam CPU'dadır.
- Kod yalnız hedef sayısı ve basit checksum kontrolü yapar. Tam alan doğrulaması ayrı testte yapılmalıdır.
- CPU ölçüm penceresi sınırları yaklaşık hizalanır. İlk gözlem yaşı saf IPC gecikmesi değildir.
- Alıcı thread durursa üretici Pipe gönderiminde bloke olabilir. Yavaş uygulama döngüsü testi bu riski sınamaz.
- D'nin ilk sürümü süreçler arası kilitle korunmuş C-Struct snapshot olmalıdır; kilitsiz seqlock ayrı uzman incelemesi gerektirir.

`verification/windows_smoke.json` yalnız Windows'ta kısa işlev kontrolüdür; Jetson performansı değildir.
Görev teslimi: D kodu, README, Jetson ortam kaydı, ham JSON'lar ve karşılaştırmalı sonuç notu.
