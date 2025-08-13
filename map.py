import os, sys, json, posixpath, time
from collections import deque
from PyQt6.QtCore import QUrl, QTimer
from PyQt6.QtWidgets import QApplication
from PyQt6.QtWebEngineWidgets import QWebEngineView
from shapely.geometry import shape, box, mapping
from shapely.ops import unary_union
from hdfs import InsecureClient

# =========================
# CONFIG
# =========================
# Archivos locales (zonas/boundary)
BOUNDARY_PATH   = 'boundary.geojson'
SAMBORONDO_PATH = 'samborondon.geojson'
NORTE_PATH      = 'norte.geojson'
CENTRO_PATH     = 'centro.geojson'
SUR_PATH        = 'sur.geojson'

# HDFS (WebHDFS del NameNode)
WEBHDFS_URL        = 'http://localhost:9870'
HDFS_USER          = os.getenv('USERNAME') or os.getenv('USER') or 'hdfs'
HDFS_CRIMES_DIR    = '/crimes_stream'                 # <- carpeta de eventos (JSON "coalesce(1)")
HDFS_COUNTS_FILE   = '/count_crime/count_crime.csv'   # <- archivo acumulado

# Timers
POLL_MS            = 10_000   # cada 10s lee HDFS
EMIT_INTERVAL_MS   = 300      # cada 300ms envía puntos a JS
POINT_TTL_MS       = 60_000   # cada punto vive 60s
BATCH_SIZE_JS      = 80       # cuántos puntos mandar por batch
MAX_QUEUE_EVENTS   = 15_000   # límite duro para no saturar memoria
BOOTSTRAP_MAX_EVENTS = 2500   # al inicio, como máximo encolar N recientes

HTML_PATH = os.path.abspath('mapa.html')

# =========================
# UTILS (archivos locales)
# =========================
def _load_json(path):
    with open(path, 'r', encoding='utf-8') as f:
        return json.load(f)

def _escape_js(obj) -> str:
    return json.dumps(obj).replace("'", "\\'")

def _load_zones():
    return {
        'samborondon': _load_json(SAMBORONDO_PATH),
        'norte':       _load_json(NORTE_PATH),
        'centro':      _load_json(CENTRO_PATH),
        'sur':         _load_json(SUR_PATH),
    }

# =========================
# HTML (sin CDN, Leaflet local)
# =========================
TEMPLATE = """<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8"/>
<title>Mapa Interactivo</title>
<link rel="stylesheet" href="assets/leaflet/leaflet.css"/>
<script src="assets/leaflet/leaflet.js"></script>
<style>
  html, body, #map { height:100%; margin:0; padding:0; background:#c6e8f7; }
  .legend {
    position:absolute; top:10px; right:10px; z-index:1000;
    background:#fff; border-radius:12px; padding:12px 14px;
    box-shadow:0 4px 14px rgba(0,0,0,.15); font:14px/1.25 system-ui, Arial, sans-serif;
    min-width:180px;
  }
  .legend h4 { margin:0 0 8px; font-size:14px }
  .legend label { display:flex; align-items:center; gap:8px; margin:6px 0; justify-content:space-between }
  .legend span.badge { min-width:40px; text-align:right; font-weight:700; }
  .legend .name{flex:1; display:flex; gap:8px; align-items:center;}
  .dot{width:10px;height:10px;border-radius:50%;}
  .dot.sambo{background:#1e90ff}
  .dot.norte{background:#28a745}
  .dot.centro{background:#ffc107}
  .dot.sur{background:#dc3545}
</style>
</head>
<body>
<div id="map"></div>

<div class="legend">
  <h4>Zonas</h4>
  <label><span class="name"><input type="checkbox" data-layer="samborondon" checked><span class="dot sambo"></span>Samborondón</span><span id="count-samborondon" class="badge">0</span></label>
  <label><span class="name"><input type="checkbox" data-layer="norte" checked><span class="dot norte"></span>Norte</span><span id="count-norte" class="badge">0</span></label>
  <label><span class="name"><input type="checkbox" data-layer="centro" checked><span class="dot centro"></span>Centro</span><span id="count-centro" class="badge">0</span></label>
  <label><span class="name"><input type="checkbox" data-layer="sur" checked><span class="dot sur"></span>Sur</span><span id="count-sur" class="badge">0</span></label>
</div>

<script>
(function(){
  // --- seguridad: si Leaflet no cargó, salimos ---
  if (typeof L === 'undefined') {
    alert('Leaflet no se pudo cargar (revisa assets/leaflet).');
    window._mapReady = false;
    return;
  }

  // 1) Inicializar mapa
  var map = L.map('map', {zoomControl:true});

  // 2) Capa base: intentamos OSM; si falla, seguimos sin tiles (puntos y polígonos igual se verán)
  try {
    var tiles = L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
      maxZoom: 19, attribution: '&copy; OpenStreetMap'
    });
    tiles.on('tileerror', function(){ console.log('tile error'); });
    tiles.addTo(map);
  } catch(e) {
    console.log('No se pudo añadir tiles:', e);
  }

  // 3) Ajuste de vista y máscara
  var bounds = JSON.parse('%%BOUNDS%%');
  map.fitBounds(bounds);

  var mask = JSON.parse('%%MASK%%');
  L.geoJSON(mask, { style:{fillColor:'#c6e8f7', color:'#c6e8f7', fillOpacity:1.0, weight:0}}).addTo(map);

  // 4) Zonas
  function st(c){ return { color:c, weight:1, fillColor:c, fillOpacity:0.15 }; }
  var layers = {
    samborondon: L.geoJSON(JSON.parse('%%SAMBO%%'),  {style:st('#1e90ff')}).addTo(map),
    norte:       L.geoJSON(JSON.parse('%%NORTE%%'),  {style:st('#28a745')}).addTo(map),
    centro:      L.geoJSON(JSON.parse('%%CENTRO%%'), {style:st('#ffc107')}).addTo(map),
    sur:         L.geoJSON(JSON.parse('%%SUR%%'),    {style:st('#dc3545')}).addTo(map)
  };
  document.querySelectorAll('input[type=checkbox][data-layer]').forEach(cb=>{
    cb.addEventListener('change', e=>{
      var key = e.target.dataset.layer;
      if(e.target.checked) layers[key].addTo(map); else map.removeLayer(layers[key]);
    });
  });

  // 5) Capa de puntos y helpers
  var pointsLayer = L.layerGroup().addTo(map);
  function addOne(lat, lon, when, info){
    var mk = L.circleMarker([lat, lon], {radius:6, weight:1, opacity:0.9, fillOpacity:0.9});
    mk.bindPopup(
      '<b>' + (info.type_of_crime||'crimen') + '</b><br/>' +
      (info.name||'') + ' ' + (info.last_name||'') + '<br/>' +
      'ID: ' + (info.id||'') + '<br/>' +
      'Sector: ' + (info.sector||'') + '<br/>' +
      'Fecha: ' + (when||'') + '<br/>' +
      'Lat: ' + lat.toFixed(6) + ' Lon: ' + lon.toFixed(6)
    );
    mk.addTo(pointsLayer);
    // auto-remover
    setTimeout(function(){ pointsLayer.removeLayer(mk); }, %%TTL_MS%%);
  }

  // 6) API global que Python invoca
  window.addPointsBatch = function(batch){
    // batch: [{lat, lon, ts, info:{...}}...]
    if(!Array.isArray(batch) || !batch.length) return;
    // dibujar lo antes posible para mantener fluidez
    batch.forEach(function(ev){ addOne(ev.lat, ev.lon, ev.ts, ev.info||{}); });
  };

  window.updateCounts = function(counts){
    function g(k){ return counts[k] || 0; }
    var ids = {
      'samborondon': 'count-samborondon',
      'norte':       'count-norte',
      'centro':      'count-centro',
      'sur':         'count-sur'
    };
    Object.keys(ids).forEach(function(k){
      var el = document.getElementById(ids[k]);
      if(el) el.textContent = g(k);
    });
  };

  window._mapReady = true;
})();
</script>
</body>
</html>
"""

def generate_html(boundary, zones):
    # bounds + máscara con shapely
    polys = [shape(f['geometry']) for f in boundary['features']]
    area  = unary_union(polys)
    minx, miny, maxx, maxy = area.bounds
    bounds = [[miny, minx], [maxy, maxx]]

    world = box(-180, -90, 180, 90)
    mask_geom = world.difference(area)
    mask_fc = {"type":"FeatureCollection","features":[{"type":"Feature","properties":{},"geometry": mapping(mask_geom)}]}

    html = (TEMPLATE
        .replace('%%BOUNDS%%', _escape_js(bounds))
        .replace('%%MASK%%',   _escape_js(mask_fc))
        .replace('%%SAMBO%%',  _escape_js(zones['samborondon']))
        .replace('%%NORTE%%',  _escape_js(zones['norte']))
        .replace('%%CENTRO%%', _escape_js(zones['centro']))
        .replace('%%SUR%%',    _escape_js(zones['sur']))
        .replace('%%TTL_MS%%', str(POINT_TTL_MS))
    )
    with open(HTML_PATH, 'w', encoding='utf-8') as f:
        f.write(html)

# =========================
# HDFS helpers (webhdfs)
# =========================
def get_hdfs_client():
    return InsecureClient(WEBHDFS_URL, user=HDFS_USER)

def list_crime_files(client, limit_last=50):
    # devuelve paths absolutos POSIX ordenados por mtime asc
    try:
        entries = client.list(HDFS_CRIMES_DIR, status=True)
    except Exception as e:
        raise RuntimeError(f'No se pudo listar {HDFS_CRIMES_DIR}: {e}')
    items = []
    for name, st in entries:
        if name.startswith('_') or name.startswith('.'):
            continue
        items.append((st['modificationTime'], posixpath.join(HDFS_CRIMES_DIR, name)))
    items.sort(key=lambda x: x[0])
    return [p for _, p in items][-limit_last:]

def read_counts(client):
    counts = {'samborondon':0,'norte':0,'centro':0,'sur':0}
    try:
        with client.read(HDFS_COUNTS_FILE, encoding='utf-8') as r:
            for line in r:
                line = line.strip()
                if not line or ',' not in line: continue
                k, v = line.split(',', 1)
                k = k.strip().lower(); 
                try: counts[k] = int(v)
                except: pass
    except Exception:
        # si no existe aún, devolvemos todo 0
        pass
    return counts

def stream_events_from_file(client, path):
    # cada línea es un objeto json con: name,last_name,id,type_of_crime,position,timestamp,sector,topic
    with client.read(path, encoding='utf-8') as r:
        for line in r:
            line = line.strip()
            if not line: continue
            try:
                obj = json.loads(line)
                pos = obj.get('position') or []
                if len(pos) != 2: continue
                lon, lat = pos[0], pos[1]
                if lon is None or lat is None: continue
                yield {
                    'lat': lat,
                    'lon': lon,
                    'ts':  obj.get('timestamp',''),
                    'info': {
                        'name': obj.get('name',''),
                        'last_name': obj.get('last_name',''),
                        'id': obj.get('id',''),
                        'type_of_crime': obj.get('type_of_crime',''),
                        'sector': obj.get('sector',''),
                        'topic': obj.get('topic','')
                    }
                }
            except Exception:
                continue

# =========================
# Ventana / lógica
# =========================
class MapWindow(QWebEngineView):
    def __init__(self, boundary, zones):
        super().__init__()
        self.setWindowTitle('Mapa Interactivo')
        self.setMinimumSize(1000, 700)

        generate_html(boundary, zones)
        self.load(QUrl.fromLocalFile(HTML_PATH))

        self.hdfs = get_hdfs_client()
        self.seen = set()
        self._bootstrapped = False

        self._pending = deque()
        self._js_batch = []
        self._page_ready = False

        # timers
        self._emit_timer = QTimer(self)
        self._emit_timer.timeout.connect(self._emit_points_batch)
        self._emit_timer.start(EMIT_INTERVAL_MS)

        self._poll_timer = QTimer(self)
        self._poll_timer.timeout.connect(self._poll_hdfs)

        # loadFinished marca página lista y arranca poll
        def on_load(ok):
            self._page_ready = True
            print('[UI] Página lista.')
            if not self._poll_timer.isActive():
                self._poll_timer.start(POLL_MS)
        self.loadFinished.connect(on_load)

        # primer poll temprano por si loadFinished tarda
        QTimer.singleShot(1500, self._poll_hdfs)
        print('[UI] HTML cargado; timers listos.')

    # ---- util: ejecutar JS sólo si la función existe
    def _call_js_func(self, name, arg_json):
        if not self._page_ready:
            return  # aún no hay JS
        # chequea existencia y llama
        code = f"""
          (function(){{
            if (typeof {name} === 'function') {{
              {name}({arg_json});
              return true;
            }} else {{
              return false;
            }}
          }})()
        """
        self.page().runJavaScript(code, lambda ok: None)

    # ---- cola/emit de puntos
    def _enqueue(self, events):
        while len(self._pending) > MAX_QUEUE_EVENTS:
            self._pending.popleft()
        self._pending.extend(events)

    def _emit_points_batch(self):
        if not self._pending:
            return
        while self._pending and len(self._js_batch) < BATCH_SIZE_JS:
            self._js_batch.append(self._pending.popleft())
        payload = json.dumps(self._js_batch, ensure_ascii=False)
        self._call_js_func('addPointsBatch', payload)
        self._js_batch.clear()

    # ---- HDFS polling
    def _poll_hdfs(self):
        try:
            counts = read_counts(self.hdfs)
            self._call_js_func('updateCounts', json.dumps(counts))

            files = list_crime_files(self.hdfs, limit_last=50)
            new_files = [f for f in files if f not in self.seen]
            if new_files:
                print('[HDFS] nuevos archivos:', new_files)

            added = 0
            for fpath in new_files:
                evs = list(stream_events_from_file(self.hdfs, fpath))
                if not self._bootstrapped:
                    remain = max(0, BOOTSTRAP_MAX_EVENTS - added)
                    if len(evs) > remain:
                        evs = evs[-remain:]
                    added += len(evs)
                if evs:
                    print(f"[MAP] encolados {len(evs)} eventos desde {posixpath.basename(fpath)}")
                    self._enqueue(evs)
                self.seen.add(fpath)

            self._bootstrapped = True
            if not self._poll_timer.isActive():
                self._poll_timer.start(POLL_MS)

        except Exception as e:
            print('[HDFS] poll falló:', e)

# =========================
# main
# =========================
def main():
    boundary = _load_json(BOUNDARY_PATH)
    zones    = _load_zones()

    app = QApplication(sys.argv)
    w = MapWindow(boundary, zones)
    w.show()
    sys.exit(app.exec())

if __name__ == '__main__':
    main()
