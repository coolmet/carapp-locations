# CarApp yer verisi

CarApp'in "Yakınımda" menüsü için Türkiye'deki yerler: 38 tür, yaklaşık 470 bin kayıt. Uygulama bu depodaki `surum.json`'a bakar ve yalnız
değişen dosyaları indirir.

- `surum.json`: veri tarihi, dosyaların boyu ve sha256'sı
- `*.bin`: her tür için bir dosya; biçimi `yerler.py`'nin başında yazar
- `roads.bin`: yollardaki hız limitleri (yaklaşık 234 bin yol parçası); biçimi `yollar.py`'nin başında yazar
- `yollar.py`: `roads.bin`'i üretir, `yerler.py`'den sonra çalışır
- `yerler.py`: dosyaları üretir. `python3 yerler.py <ara klasör> .`
- Her ayın 23'ünde GitHub Actions veriyi kendisi yeniler; elle: Actions → Veriyi yenile → Run workflow

## Kaynak ve lisans

**`roads.bin`:** © [OpenStreetMap](https://www.openstreetmap.org/copyright) katkıda bulunanlar, [Open Database License (ODbL) 1.0](https://opendatacommons.org/licenses/odbl/1-0/);
Overture Maps'in transportation temasından alınmış, yalnız limitli yollar seçilip sadeleştirilmiştir. Bu dosya ODbL ile yeniden paylaşılabilir.

**Yer listeleri:**

[Overture Maps Foundation](https://overturemaps.org), places teması. Seçilmiş türler alınmış, temizlenmiş ve yinelenenler birleştirilmiştir.

- Meta, Microsoft, Uberall, PinMeTo, OpenTravel, DAC: CDLA Permissive 2.0
- Foursquare OS Places, © Foursquare Labs, Inc.: Apache 2.0
- AllThePlaces: CC0

Veri eksik ya da eski olabilir.
