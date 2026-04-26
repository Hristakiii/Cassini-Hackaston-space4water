# AquaMK — Водна Мониторинг Платформа

Full-stack water monitoring dashboard for Macedonia (Vardar river, Lake Ohrid, Lake Prespa).

## Stack
- **Backend**: Pure Python 3 stdlib — no external dependencies
- **Frontend**: Vanilla HTML/CSS/JS + Leaflet.js + Chart.js
- **Real-time**: Server-Sent Events (SSE) — 30s sensor refresh cycle
- **Storage**: SQLite (auto-created on first run)

## Quick Start
```bash
cd aquamk/
python3 server.py
# Open http://localhost:8000
```
Or use the startup script:
```bash
chmod +x start.sh && ./start.sh
```

## Real Data Sources (no credentials required)

| Source | Parameters | Refresh |
|--------|-----------|---------|
| **Open-Meteo / ERA5+ECMWF** | Air temp → water temp model, precipitation for turbidity | 15 min |
| **GloFAS v4 / Copernicus EMS** | Real river discharge (m³/s) → water level via rating curves | 1 h |
| **EUREF EPN (SKOP00MKD, OHRI00MKD)** | GNSS positioning error (URE) | per request |
| **ESSP NAGU feed** | EGNOS operational status + active advisories | 30 min |

### Water quality parameters — how they are derived

| Parameter | Source |
|-----------|--------|
| **Water temperature** | Open-Meteo air temp + empirical lag (rivers α=0.85, lakes α=0.60) |
| **Dissolved oxygen** | Benson & Krause (1984) saturation formula from T_water |
| **Turbidity** | Baseline × Open-Meteo precipitation uplift factor |
| **Water level (rivers)** | GloFAS discharge → Manning-type rating curve |
| **Water level (lakes)** | GloFAS proxy basin signal + hypsometry offset |
| **WQI** | Computed from real parameters — NSF-WQI method (4-parameter) |
| **Conductivity** | Seasonal ion model (snow-melt dilution cycle) |
| **Chl-a** | Temperature-driven bloom model (peak Apr–Jul) |

## Credentials-based APIs (optional)

### Copernicus Dataspace — Sentinel-2 NDWI
```bash
export COPERNICUS_CLIENT_ID=your_id
export COPERNICUS_CLIENT_SECRET=your_secret
```
Register at: https://dataspace.copernicus.eu

### EGNUS SensorThings — real-time in-situ sensors
```bash
export EGNUS_API_KEY=your_key
```
Contact: https://data.egnus.eu

## API Endpoints
| Method | Path | Description |
|--------|------|-------------|
| GET | `/` | Frontend app |
| GET | `/api/data` | Latest sensor readings + 48h history |
| GET | `/api/glofas` | Raw GloFAS discharge data per station |
| GET | `/api/egnos` | EGNOS NAGU status from ESSP |
| GET | `/api/weather` | Open-Meteo weather + flood risk |
| GET | `/api/reports` | Community pollution reports |
| POST | `/api/reports` | Submit new report (JSON or multipart) |
| GET | `/api/factories` | Industrial pollution sources |
| GET | `/api/stream` | SSE real-time stream |

## POST /api/reports — JSON body
```json
{
  "location":    "Вардар — Скопје",
  "description": "Пена и непријатен мирис кај мостот",
  "severity":    "high",
  "lat":         41.9981,
  "lng":         21.4254,
  "image_b64":   "data:image/jpeg;base64,..."
}
```

## File Structure
```
aquamk/
├── server.py      ← Python backend (stdlib only)
├── index.html     ← Frontend SPA
├── start.sh       ← Startup script
├── aquamk.db      ← SQLite DB (auto-created)
└── uploads/       ← Uploaded images (auto-created)
```


Full-stack water monitoring dashboard for Macedonia (Vardar river, Lake Ohrid, Lake Prespa).

## Stack
- **Backend**: Pure Python 3 stdlib — no external dependencies
- **Frontend**: Vanilla HTML/CSS/JS + Leaflet.js + Chart.js
- **Real-time**: Server-Sent Events (SSE) — 30s sensor refresh cycle
- **Storage**: SQLite (auto-created on first run)

## Quick Start
```bash
cd aquamk/
python3 server.py
# Open http://localhost:8000
```
Or use the startup script:
```bash
chmod +x start.sh && ./start.sh
```

## API Endpoints
| Method | Path | Description |
|--------|------|-------------|
| GET | `/` | Frontend app |
| GET | `/api/data` | Latest sensor readings + 48h history |
| GET | `/api/reports` | Community pollution reports |
| POST | `/api/reports` | Submit new report (JSON or multipart) |
| GET | `/api/stream` | SSE real-time stream |

## POST /api/reports — JSON body
```json
{
  "location":    "Вардар — Скопје",
  "description": "Пена и непријатен мирис кај мостот",
  "severity":    "high",
  "lat":         41.9981,
  "lng":         21.4254,
  "image_b64":   "data:image/jpeg;base64,..."
}
```

## Connecting Real APIs

### Copernicus Dataspace
```python
# In server.py → generate_readings()
# Replace chl_a simulation with:
import urllib.request, json

def fetch_sentinel3_chl(lat, lng):
    token = get_copernicus_token(CLIENT_ID, CLIENT_SECRET)
    # Sentinel-3 OLCI L2 — Chl-a product
    url = f"https://sh.dataspace.copernicus.eu/api/v1/statistics"
    # See: https://documentation.dataspace.copernicus.eu
    ...
```

### Galileo GNSS (GSC)
```python
# Real GNSS positioning accuracy via EUREF EPN stations
url = "https://www.epncb.oma.be/_productsservices/data/..."
```

### EGNUS Sensor Network
```python
# WaterML 2.0 / SensorThings API
url = f"https://data.egnus.eu/api/v2/observations?featureOfInterest={STATION_ID}"
headers = {"X-API-Key": EGNUS_API_KEY}
```

## File Structure
```
aquamk/
├── server.py      ← Python backend (stdlib only)
├── index.html     ← Frontend SPA
├── start.sh       ← Startup script
├── aquamk.db      ← SQLite DB (auto-created)
└── uploads/       ← Uploaded images (auto-created)
```
