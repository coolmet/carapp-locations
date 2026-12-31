"""Türkiye'deki hız limitlerini Overture Maps'in yol verisinden (tema: transportation, kaynağı OpenStreetMap, ODbL) çıkarır.
Kullanım: python3 yollar.py <ara klasör> <çıktı klasörü>     Gerekenler: pip install pyarrow fsspec aiohttp requests
roads.bin'i yazar ve surum.json'daki "roads" kaydını yeniler; önce yerler.py çalışmalıdır. Çıktı, coolmet/carapp-locations deposudur.

Limiti yazmayan parça, aynı adlı caddenin 1 km içindeki parçaları tek bir limitte birleşiyorsa onu alır.
Dosya: int hücre sayısı; her hücre için short enlem, short boylam (onda bir derece), int başlangıç, int uzunluk; ardından hücrelerin
gzip'li metni. Satır: limit \\t tek yön (0/1) \\t enlem boylam enlem boylam… (hücrenin köşesine göre, sonrakiler bir öncekine göre; 1e-5 derece)."""
import collections, concurrent.futures, gzip, hashlib, json, math, os, pickle, re, struct, sys, time

BASE = 'https://overturemaps-us-west-2.s3.amazonaws.com'
CELL = 0.1
BOX = dict(xmin=25.6, xmax=44.9, ymin=35.7, ymax=42.2)
DRIVE = {'motorway', 'trunk', 'primary', 'secondary', 'tertiary', 'unclassified', 'residential', 'living_street', 'service'}


def line(wkb):
    end = '<' if wkb[0] == 1 else '>'
    count = struct.unpack(end + 'I', wkb[5:9])[0]
    flat = struct.unpack(f'{end}{2 * count}d', wkb[9:9 + 16 * count])
    return list(zip(flat[1::2], flat[::2]))


def limit(rules):
    """Bütün parçada ve araçlarda geçerli olan; yöne göre değişiyorsa küçüğü."""
    found = []
    for rule in rules or []:
        top, when = rule.get('max_speed'), rule.get('when') or {}
        if not top or not top.get('value') or when.get('during') or when.get('using') or when.get('mode') or when.get('vehicle') or when.get('recognized'): continue
        value = top['value'] * (1.609 if top.get('unit') == 'mph' else 1)
        if 5 <= value <= 140: found.append(int(value))
    return min(found) if found else None


def one_way(rules):
    return any(r.get('access_type') == 'denied' and (r.get('when') or {}).get('heading') == 'backward' and not (r.get('when') or {}).get('mode') for r in rules or [])


def simple(points, slack=2.5e-5):
    """Douglas-Peucker; yaklaşık 2,5 metre."""
    if len(points) < 3: return points
    (ay, ax), (by, bx) = points[0], points[-1]
    dy, dx = by - ay, bx - ax
    size = math.hypot(dy, dx)
    far, at = 0, 0
    for i in range(1, len(points) - 1):
        y, x = points[i]
        d = abs(dx * (y - ay) - dy * (x - ax)) / size if size else math.hypot(y - ay, x - ax)
        if d > far: far, at = d, i
    return simple(points[:at + 1], slack)[:-1] + simple(points[at:], slack) if far > slack else [points[0], points[-1]]


def fetch(work):
    import fsspec, pyarrow.parquet as pq, requests
    release = re.findall(r'<Prefix>release/([^<]+)/</Prefix>', requests.get(f'{BASE}/?list-type=2&prefix=release/&delimiter=/').text)[-1]
    keys = re.findall(r'<Key>([^<]+parquet)</Key>', requests.get(f'{BASE}/?list-type=2&prefix=release/{release}/theme=transportation/type=segment/').text)
    fs = fsspec.filesystem('https')

    def groups(key):
        meta = pq.ParquetFile(fs.open(f'{BASE}/{key}', block_size=2 << 20)).metadata
        names = [meta.schema.column(i).path for i in range(meta.num_columns)]
        for g in range(meta.num_row_groups):
            s = {p: meta.row_group(g).column(names.index('bbox.' + p)).statistics for p in BOX}
            if s['xmin'].min <= BOX['xmax'] and s['xmax'].max >= BOX['xmin'] and s['ymin'].min <= BOX['ymax'] and s['ymax'].max >= BOX['ymin']: yield key, g

    def read(item):
        for attempt in range(4):
            try:
                file = pq.ParquetFile(fs.open(f'{BASE}/{item[0]}', block_size=4 << 20, cache_type='readahead'))
                table = file.read_row_group(item[1], columns=['names.primary', 'subtype', 'class', 'speed_limits', 'access_restrictions', 'bbox', 'geometry'])
                break
            except Exception:
                if attempt == 3: raise
                time.sleep(3)
        rows = []
        for r in table.to_pylist():
            if r['subtype'] != 'road' or r['class'] not in DRIVE: continue
            b = r['bbox']
            if not (BOX['xmin'] < b['xmin'] < BOX['xmax'] and BOX['ymin'] < b['ymin'] < BOX['ymax']): continue
            name, top = (r['names'] or {}).get('primary'), limit(r['speed_limits'])
            if top is None and (not name or r['class'] == 'service'): continue # tamamlanamaz
            rows.append((name, r['class'], top, one_way(r['access_restrictions']), simple(line(r['geometry']))))
        return rows

    with concurrent.futures.ThreadPoolExecutor(12) as pool:
        items = [g for part in pool.map(lambda k: list(groups(k)), keys) for g in part]
        out = []
        for i, rows in enumerate(pool.map(read, items)):
            out += rows
            if i % 40 == 0: print(i, len(items), len(out), flush=True)
    return release, out


def main(work, target):
    os.makedirs(work, exist_ok=True)
    path = os.path.join(work, 'yollar.pkl')
    if not os.path.exists(path):
        with open(path, 'wb') as file: pickle.dump(fetch(work), file)
    with open(path, 'rb') as file: release, roads = pickle.load(file)

    def middle(points): return points[len(points) // 2]
    known = collections.defaultdict(list)
    for name, kind, top, _, points in roads:
        if top and name:
            y, x = middle(points)
            known[name, int(y * 100), int(x * 100)].append((y, x, top))
    cells = collections.defaultdict(list)
    given = filled = 0
    for name, kind, top, single, points in roads:
        if top is None:
            y, x = middle(points)
            near = {t for dy in (-1, 0, 1) for dx in (-1, 0, 1) for (a, b, t) in known.get((name, int(y * 100) + dy, int(x * 100) + dx), ())
                    if math.hypot((a - y) * 111190, (b - x) * 111190 * math.cos(math.radians(y))) < 1000}
            if len(near) != 1: continue
            top = near.pop()
            filled += 1
        else: given += 1
        cy, cx = math.floor(points[0][0] / CELL), math.floor(points[0][1] / CELL)
        py, px, numbers = round(cy * CELL * 1e5), round(cx * CELL * 1e5), []
        for y, x in points:
            y, x = round(y * 1e5), round(x * 1e5)
            numbers += [y - py, x - px]
            py, px = y, x
        cells[cy, cx].append(f"{top}\t{int(single)}\t{' '.join(map(str, numbers))}")
    if given < 100_000: sys.exit('Beklenenden az limit çıktı, yayınlanmamalı')
    body, head = b'', struct.pack('>i', len(cells))
    for (cy, cx), lines in sorted(cells.items()):
        packed = gzip.compress('\n'.join(sorted(lines)).encode(), 9, mtime=0)
        head += struct.pack('>hhii', cy, cx, len(body), len(packed))
        body += packed
    with open(os.path.join(target, 'roads.bin'), 'wb') as file: file.write(head + body)
    index = os.path.join(target, 'surum.json')
    with open(index) as file: about = json.load(file)
    about['files']['roads'] = {'size': len(head) + len(body), 'sha256': hashlib.sha256(head + body).hexdigest(), 'count': given + filled}
    with open(index, 'w') as file: json.dump(about, file, indent=1)
    print(f'{release}: {given} yazılı, {filled} tamamlanan, {len(cells)} hücre, {(len(head) + len(body)) / 1e6:.2f} MB')


if __name__ == '__main__': main(sys.argv[1], sys.argv[2])
