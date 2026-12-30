"""Yakınımda menüsünün yerlerini Overture Maps verisinden çıkarır (https://overturemaps.org, tema: places).
Kullanım: python3 yerler.py <ara klasör> <çıktı klasörü>     Gerekenler: pip install duckdb pyarrow fsspec aiohttp requests
İlk çalışmada Türkiye'nin bütün yerlerini ara klasöre indirir (yaklaşık 115 MB), sonra *.bin dosyalarını ve
surum.json'ı (veri tarihi, dosyaların boyu ve sha256'sı) yazar. Çıktı, coolmet/carapp-locations deposudur.

Dosya: int hücre sayısı; her hücre için short enlem, short boylam (çeyrek derece), int başlangıç, int uzunluk; ardından hücrelerin
gzip'li metni. Satır: enlem farkı \\t boylam farkı (1e-5 derece) \\t ad \\t adres \\t telefon."""
import collections, concurrent.futures, gzip, math, os, pickle, re, struct, sys, unicodedata
import duckdb

import hashlib, json

BASE = 'https://overturemaps-us-west-2.s3.amazonaws.com'
OUT = sys.argv[2]
CELL = 0.25


def download(path):
    import fsspec, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq, requests
    release = re.findall(r'<Prefix>release/([^<]+)/</Prefix>', requests.get(f'{BASE}/?list-type=2&prefix=release/&delimiter=/').text)[-1]
    listing = requests.get(f'{BASE}/?list-type=2&prefix=release/{release}/theme=places/type=place/').text
    fs = fsspec.filesystem('https')
    box = dict(xmin=25.6, xmax=44.9, ymin=35.7, ymax=42.2)

    def groups(key):
        meta = pq.ParquetFile(fs.open(f'{BASE}/{key}', block_size=1 << 20)).metadata
        names = [meta.schema.column(i).path for i in range(meta.num_columns)]
        for g in range(meta.num_row_groups):
            s = {p: meta.row_group(g).column(names.index('bbox.' + p)).statistics for p in box}
            if s['xmin'].min <= box['xmax'] and s['xmax'].max >= box['xmin'] and s['ymin'].min <= box['ymax'] and s['ymax'].max >= box['ymin']:
                yield key, g

    def read(item):
        file = pq.ParquetFile(fs.open(f'{BASE}/{item[0]}', block_size=4 << 20, cache_type='readahead'))
        table = file.read_row_group(item[1], columns=[
            'names.primary', 'brand.names.primary', 'confidence', 'taxonomy.primary', 'basic_category', 'operating_status', 'phones.list.element',
            'addresses.list.element.freeform', 'addresses.list.element.locality', 'addresses.list.element.country', 'bbox.xmin', 'bbox.ymin'])
        x, y = pc.struct_field(table['bbox'], 'xmin'), pc.struct_field(table['bbox'], 'ymin')
        return table.filter(pc.and_(pc.and_(pc.greater(x, box['xmin']), pc.less(x, box['xmax'])), pc.and_(pc.greater(y, box['ymin']), pc.less(y, box['ymax']))))

    with concurrent.futures.ThreadPoolExecutor(12) as pool:
        items = [g for part in pool.map(lambda k: list(groups(k)), re.findall(r'<Key>([^<]+parquet)</Key>', listing)) for g in part]
        pq.write_table(pa.concat_tables(pool.map(read, items), promote_options='default'), path)
    with open(path + '.txt', 'w') as file: file.write(release)
    print('Overture', release)


def fold(text):
    text = (text or '').replace('ı', 'i').replace('I', 'i').lower()
    return ''.join(c for c in unicodedata.normalize('NFD', text) if not unicodedata.combining(c))


BANKS = r'bank|ziraat|garanti|vakif|yapi ?kredi|\bteb\b|\bing\b|\bqnb\b|kuveyt|albaraka|hsbc|seker|enpara|finans'
CASH = r'\batm\b|bankamatik|paramatik'
SHOPS = r'store|market|shopping|retail|grocery|supermarket'
NOT_SHOP = r'iletisim|depo|\batm\b|lojistik|bolge mud|genel mud'


TRANSIT_NOT = r'\bcafe|kafe|restoran|restaurant|lokanta|lezzet|kahve|cay |bufe|market|\batm\b|bank|otel|hotel|camii|insaat|emlak|dugun|tantuni|kofte|kebap|pide|cigkofte|doner|tekel'


def chain(pattern):
    return lambda k, b, n, m: re.search(pattern, m or n) and re.search(SHOPS, k + b) and not re.search(NOT_SHOP, n + ' ' + m)


# tür: (seçici(sınıf, ana sınıf, ad, marka), en az güven, aynı yer sayılan uzaklık m)
KINDS = {
    'fuel': (lambda k, b, n, m: k in ('gas_station', 'fueling_station'), .5, 60),
    'hospital': (lambda k, b, n, m: re.search(r'hastane|hospital|medical park|medicana|medipol|tip merkezi', n)
                 and re.search(r'hospital|medical|health|emergency', k + b)
                 and not re.search(r'servis|bolum|klini|\bkat\b|blok|triaj|kantin|otopark|yogun|veteriner|\bdis\b|\bvet\b|laborat|acil|dr\b|kafe|cafe|hastanesinde', n), .55, 250),
    'police': (lambda k, b, n, m: k == 'police_station' and re.search(r'polis|police|emniyet|karakol|jandarma|trafik|amirlig', n)
               and not re.search(r'noter|polisaj', n), .5, 120),
    'mosque': (lambda k, b, n, m: k == 'muslim_place_of_worship' and re.search(r'cami|mescit|mescid|mosque', n), .4, 80),
    'pharmacy': (lambda k, b, n, m: re.search(r'eczane|\becz\b|pharmacy', n) and re.search(r'pharm|drug|health|medical', k + b), .45, 40),
    'hotel': (lambda k, b, n, m: k in ('hotel', 'motel', 'hostel', 'resort', 'guest_house', 'bed_and_breakfast', 'lodging')
              and re.search(r'\botel|hotel|pansiyon|hostel|motel|resort|konak|suit|apart|bungalov|inn\b|palas|palace', n) and not re.search(r'restoran|dugun|sitesi|gazete', n), .6, 60),
    'bank': (lambda k, b, n, m: k in ('bank', 'bank_or_credit_union') and re.search(BANKS, n + ' ' + m) and not re.search(CASH, n), .5, 100),
    'atm': (lambda k, b, n, m: k == 'atm' or k in ('bank', 'bank_or_credit_union') and re.search(CASH, n), .5, 25),
    'restaurant': (lambda k, b, n, m: b in ('restaurant', 'fast_food_restaurant'), .65, 40),
    'kebab': (lambda k, b, n, m: re.search(r'kebap|kebab|ocakbas', n) and re.search(r'restaurant|eat|food|dining', k + b), .55, 40),
    'dessert': (lambda k, b, n, m: re.search(r'tatli|baklava|kunefe|muhalleb|dondurma|waffle|sutlac|dessert', n) and re.search(
        r'dessert|bakery|restaurant|cafe|food|ice_cream|candy|pastry|eat', k + b) and not re.search(r'toptan|makine', n), .5, 40),
    'repair': (lambda k, b, n, m: k in ('automotive_repair', 'auto_body_shop', 'automotive_service') and not re.search(r'lastik|yikama|ekspertiz|kiralama', n), .5, 40),
    'tyres': (lambda k, b, n, m: k in ('tire_dealer_and_repair', 'tire_shop') or b in ('automotive_service', 'vehicle_parts_store') and re.search(r'lastik|\brot\b|jant', n), .45, 40),
    'school': (lambda k, b, n, m: k in ('elementary_school', 'middle_school', 'high_school', 'school', 'private_school', 'public_school')
               and re.search(r'okul|lise|kolej|college|school|koleji|egitim', n) and not re.search(r'servis|kantin|anaokul|surucu|kurs|mezun|sinif', n), .55, 120),
    'university': (lambda k, b, n, m: re.search(r'universitesi$|university$|universitesi.*kampus', n) and re.search(r'college|univers|educat|school', k + b)
                   and not re.search(r'kantin|yurt|kulub|cocuk|virtual|toplul|hazirlik kurs|mezun|hastane|bolum', n), .55, 250),
    'gym': (lambda k, b, n, m: k == 'gym' and not re.search(r'parki$', n) or re.search(r'fitness|spor salon|\bgym\b|spor merkez', n) and re.search(r'sport|fitness|gym', k + b), .55, 40),
    'pool': (lambda k, b, n, m: k == 'swimming_pool' and not re.search(r'temizl|kimyasal|insaat|yapi|bakim|malzeme|site|evleri|bolge|konut|residence|rezidans', n)
             or re.search(r'yuzme havuz|olimpik havuz|kapali havuz', n) and re.search(r'sport|pool|swim|gym|recrea', k + b), .5, 80),
    'massage': (lambda k, b, n, m: re.search(r'masaj|massage|\bspa\b', n) and re.search(r'spa|massage|wellness|beauty', k + b) and not re.search(r'ins\b|insaat|havuz|nail|tirnak', n), .55, 40),
    'bus': (lambda k, b, n, m: re.search(r'otogar|otobus|terminal|durag|\bdurak\b|metrobus|bus station|peron', n) and re.search(r'bus_station|transport', k + b)
            and not re.search(TRANSIT_NOT + r'|taksi|taxi|tramvay|antray|hastane|arastirma|tren|metro\b|\bgari?\b|domestic|international|havaliman|airport|dolum|konteyner|kargo|lojistik', n), .4, 60),
    'rail': (lambda k, b, n, m: re.search(r'station|istasyon|\bgari?\b|\btren|tramvay|metro\b|marmaray|\bizban|\byht\b|durag', n)
             and (k in ('train_station', 'metro_station', 'light_rail_and_subway_station') or k in ('travel_and_transportation', 'bus_station') and re.search(r'tramvay|marmaray|\bizban|metro istasyon|tren (istasyon|gar)|tren durag', n))
             and not re.search(TRANSIT_NOT + r'|otobus|otogar|terminal|taksi|turizm|bus station|routiere|lojistik|ekspres', n), .4, 150),
    'taxi': (lambda k, b, n, m: re.search(r'\btaksi(si)?\b|\btaxi\b', n) and k in ('taxi_service', 'travel_and_transportation', 'taxi_or_ride_share_service', '')
             and not re.search(r'hotel|otel|taksici|plaka|devir|muhasebe|sigorta|cafe|camii', n), .4, 60),
    'notary': (lambda k, b, n, m: re.search(r'noter|notary', n) and not re.search(r'yaninda|karsisi|cafe|kahve|bufe|kirtasiye|\batm\b|otopark|tercume|ceviri|birligi|arac satis', n)
               and k in ('notary_public', 'government_office', 'legal_service', 'lawyer', 'professional_service', 'public_service', ''), .4, 40),
    'dentist': (lambda k, b, n, m: (b == 'dental_clinic' or re.search(r'\bdis (hek|klin|pol|tabib)|dental|agiz ve dis|\bdent', n) and k in ('doctors_office', 'hospital', 'health_care', 'outpatient_care_facility', ''))
                and not re.search(r'laborat|\blab\b|depo|malzeme|dis ticaret|cephe|implant sistem|protez lab|medikal', n), .5, 30),
    'bakery': (lambda k, b, n, m: (k == 'bakery' or k in ('cafe', 'dessert_shop', 'patisserie_cake_shop', 'bagel_shop', 'shopping', '')) and re.search(
        r'\bfirin|pasta(ne|ci|h)|patisser|unlu ?mam|borek|simit|ekmek|bakery|\bcake|kurabiye|pogaca', n) and not re.search(r'dekor|makin|makina|ekipman|malzeme|sanayi firin|toptan|firincilar od', n), .5, 40),
    'bar': (lambda k, b, n, m: re.search(r'\bbar\b|\bpub\b|\bclub\b|\bkulup\b|\bdisco|disko|meyhane|birahane|taverna|turku ?evi|gece kulubu|night|beer|cocktail', n)
            and b in ('bar', 'dance_club', 'nightlife_venue', 'lounge') and not re.search(r'spor|sport|fitness|gym|kahve|kirahat|tekel|juice|vitamin|nargile|beach|otomotiv|oto\b|car club|fan club|yelken|tenis|futbol|binicilik|cocuk', n), .5, 40),
    'beauty': (lambda k, b, n, m: re.search(r'guzellik|beauty|estetik|epilasyon|lazer|cilt bakim|protez tirnak|\bnail|kirpik|\bbrow', n)
               and k in ('beauty_salon', 'nail_salon', 'laser_hair_removal', 'spa', 'skin_care', 'personal_or_beauty_service', 'hair_salon', 'hair_removal')
               and not re.search(r'erkek|berber|barber|malzeme|toptan|kurs|akademi', n), .5, 30),
    'hair': (lambda k, b, n, m: re.search(r'kuafor|berber|barber|coiffeur|hair|\bsac\b', n) and k in ('hair_salon', 'barber', 'spa', 'beauty_salon', 'nail_salon', 'personal_or_beauty_service', 'hair_stylist')
             and not re.search(r'\bpet\b|kopek|kedi|\boto\b|sac ekim|transplant|malzeme|toptan|protez sac|kurs|akademi', n), .5, 30),
    'florist': (lambda k, b, n, m: (k == 'florist' or re.search(r'cicek|florist|flower|orkide', n) and k in ('flowers_and_gifts_store', 'party_and_event_planning', 'nursery_and_gardening_store', 'shopping', ''))
                and not re.search(r'cicek (sokak|mah|apart|sitesi|pasaj|bufe|lokanta|market)|yapay|toptan|kres|anaokul', n), .5, 40),
    'mall': (lambda k, b, n, m: k in ('shopping_mall', 'outlet_store') and re.search(r'\bavm\b|alisveris (ve \w+ )?merkez|(?<!s)mall\b|outlet|\bforum\b|shopping (center|centre|mall)|\bpark ?avm', n)
             and not re.search(CASH + r'|market|gross|giyim|mobilya|hali\b|tekstil|ucuz|zuccac|gida|ceyiz|yapi|insaat|makina|makine|bahce|hirdavat|spot|toki|sarkuteri|manav|kasap|gratis|\bcafe|kahve|coffee|magaza|elektron|telefon|kundura|ayakkabi|\btl\b|1 milyon|milyoncu|petshop|oyuncak|kirtasiye', n), .6, 250),
    'tour': (lambda k, b, n, m: re.search(r'muze|museum|\bkale(si)?\b|castle|antik|ancient|harabe|oren ?yer|hoyu[kg]|saray[ıi]?\b|(topkapi|dolmabahce|beylerbeyi|ciragan|yildiz|kucuksu).*palace|\bkulesi|(galata|maiden.?s|clock) tower|kervansaray|turbe|\bhani\b|anit|kaya mezar|\bmagara|selale|kanyon|\bkoprusu|sarnic|bedesten|kapali ?carsi|yeralti sehri|tarihi|manastir|\bkilise|church|medrese|\bhamami\b|unesco', n)
             and (b in ('historic_site', 'museum', 'monument', 'castle') or k in ('tourist_attraction', 'national_park', 'waterfall', 'cave', 'landmark_and_historical_building'))
             and not re.search(r'apart|sitesi|\bsite\b|insaat|konut|evleri|residence|rezidans|mahalle|\bmah\b|caddesi|sokak|sokag|kafe|cafe|restoran|restaurant|lokanta|kofte|doner|kebap|pide|borek|otel|hotel|emlak|dugun|market|okul|lise|anitli|\bkoyu\b|belediye|mudurlug|konagi ?cafe|nakliyat|turizm|\bplaza|teras|hastane|kuyumcu|petrol|bufe|kahve|dernek|dernegi|otopark|kuafor|berber|servis|durag|tekstil|kasap|simit|firin|pastane|\boto\b|manzara|esnaf|toki', n), .4, 150),
    'bim': (chain(r'^bim\b(?! ?kod)'), .45, 40),
    'a101': (chain(r'\ba ?-?101\b'), .5, 40),
    'sok': (chain(r'^sok\b'), .5, 40),
    'migros': (chain(r'\b(m+ )?migros'), .5, 70),
    'carrefour': (chain(r'carrefour'), .5, 40),
    'teknosa': (chain(r'teknosa'), .5, 60),
    'mediamarkt': (chain(r'media ?markt'), .5, 100),
    'vatan': (chain(r'vatan bilgisayar|vatan computer'), .5, 80),
}
CHAINS = {'bim': 'BİM', 'a101': 'A101', 'sok': 'ŞOK', 'migros': 'Migros', 'carrefour': 'CarrefourSA', 'teknosa': 'Teknosa', 'mediamarkt': 'MediaMarkt', 'vatan': 'Vatan Bilgisayar'}


def clean(text, most):
    text = re.sub(r'\s+', ' ', text or '').strip(' ,.-/')
    text = re.sub(r'[ ,/]*(T(ü|u)rkiye|TÜRKİYE|TURKEY|Turkey)$', '', text)
    return text if len(text) <= most else text[:most - 1].rstrip() + '…'


def title(kind, name, brand):
    if kind == 'atm':
        if brand: return brand if re.search(CASH, fold(brand)) else f'{brand} ATM'
        return name if re.search(BANKS + '|' + CASH, fold(name)) else f'ATM {name}'
    if kind in CHAINS: brand = CHAINS[kind]
    if brand and kind in ('bank', 'fuel', *CHAINS) and fold(brand) not in fold(name): return f'{brand} {name}'
    return name


def phone(text):
    digits = re.sub(r'\D', '', text or '')
    digits = digits.removeprefix('00').removeprefix('90').lstrip('0')
    return '0' + digits if len(digits) == 10 else digits if len(digits) in (4, 7) else ''


def main(work):
    os.makedirs(work, exist_ok=True)
    path = os.path.join(work, 'tr2.parquet')
    if not os.path.exists(path): download(path)
    rows = duckdb.sql(f"""select names.primary, brand.names.primary, confidence, coalesce(taxonomy.primary,''), coalesce(basic_category,''),
        phones[1], addresses[1].freeform, addresses[1].locality, bbox.xmin, bbox.ymin from '{path}'
        where addresses[1].country='TR' and names.primary is not null and coalesce(operating_status,'') <> 'permanently_closed'""").fetchall()
    chosen = {k: [] for k in KINDS}
    for name, brand, sure, k, b, tel, street, town, lon, lat in rows:
        n, m = fold(name), fold(brand)
        for kind, (pick, least, _) in KINDS.items():
            if sure >= least and pick(k, b, n, m): chosen[kind].append((sure, name, brand, tel, street, town, lat, lon))
    os.makedirs(OUT, exist_ok=True)
    files = {}
    for kind, list_ in chosen.items():
        same = KINDS[kind][2]
        seen = collections.defaultdict(list)
        cells = collections.defaultdict(list)
        kept = 0
        for sure, name, brand, tel, street, town, lat, lon in sorted(list_, key=lambda r: -r[0]):
            label = clean(title(kind, clean(name, 60), clean(brand, 40) or None), 64)
            # Aynı zincirin ya da adı aynı başlayan yerin yakındaki ikinci kaydı
            mark = kind if kind in CHAINS else re.sub(r'\W', '', fold(brand or name))[:7]
            step = 0.004
            gx, gy = int(lon / step), int(lat / step)
            near = (o for dx in (-1, 0, 1) for dy in (-1, 0, 1) for o in seen[mark, gx + dx, gy + dy])
            if any(math.hypot((lat - a) * 111190, (lon - o) * 111190 * math.cos(math.radians(lat))) < same for a, o in near): continue
            seen[mark, gx, gy].append((lat, lon))
            address = clean(street, 72)
            if town and fold(town) not in fold(address) and len(town) < 25: address = f'{address}, {town}' if address else town
            if kind == 'atm' and brand and not address: address = clean(name, 60)
            cy, cx = math.floor(lat / CELL), math.floor(lon / CELL)
            cells[cy, cx].append((round((lat - cy * CELL) * 1e5), round((lon - cx * CELL) * 1e5), label, address, phone(tel)))
            kept += 1
        body, head = b'', struct.pack('>i', len(cells))
        for (cy, cx), items in sorted(cells.items()):
            packed = gzip.compress('\n'.join('\t'.join(str(v).replace('\t', ' ').replace('\n', ' ') for v in item) for item in sorted(items)).encode(), 9, mtime=0)
            head += struct.pack('>hhii', cy, cx, len(body), len(packed))
            body += packed
        with open(os.path.join(OUT, kind + '.bin'), 'wb') as file: file.write(head + body)
        files[kind] = {'size': len(head) + len(body), 'sha256': hashlib.sha256(head + body).hexdigest(), 'count': kept}
        print(f'{kind:11} {len(list_):7} -> {kept:7}  {(len(head) + len(body)) / 1e6:5.2f} MB')

    # Kaynak bozulursa yarım liste yayılmasın
    if sum(f['count'] for f in files.values()) < 250_000: sys.exit('Beklenenden az yer çıktı, yayınlanmamalı')
    release = open(path + '.txt').read().strip()
    with open(os.path.join(OUT, 'surum.json'), 'w') as file: json.dump({'format': 1, 'date': release[:10], 'files': files}, file, indent=1)


main(sys.argv[1])
