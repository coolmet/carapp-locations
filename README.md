# CarApp yer verisi

CarApp'in "Yakınımda" menüsü için Türkiye'deki yerler: 26 tür, yaklaşık 360 bin kayıt. Uygulama bu depodaki `surum.json`'a bakar ve yalnız
değişen dosyaları indirir.

- `surum.json`: veri tarihi, dosyaların boyu ve sha256'sı
- `*.bin`: her tür için bir dosya; biçimi `yerler.py`'nin başında yazar
- `yerler.py`: dosyaları üretir. `python3 yerler.py <ara klasör> .`
- Her ayın 23'ünde GitHub Actions veriyi kendisi yeniler; elle: Actions → Veriyi yenile → Run workflow

## Kaynak ve lisans

[Overture Maps Foundation](https://overturemaps.org), places teması. Seçilmiş türler alınmış, temizlenmiş ve yinelenenler birleştirilmiştir.

- Meta, Microsoft, Uberall, PinMeTo, OpenTravel, DAC: CDLA Permissive 2.0
- Foursquare OS Places, © Foursquare Labs, Inc.: Apache 2.0
- AllThePlaces: CC0

Veri eksik ya da eski olabilir.
