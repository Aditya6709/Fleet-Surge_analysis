# Fleet Surge Dashboard

Browser (HTML/CSS/JS) -> Node/Express API -> MySQL (Docker)

## Files

| File | Purpose |
|---|---|
| `server.js` | Express API (`/api/dashboard?range=1m|5m|15m|1h`) + serves the UI |
| `simulate.js` | Fills `zone_window_metrics` / `surge_alerts` with live demo data |
| `index.html`, `style.css`, `app.js` | The dashboard |

## Run

```bash
docker compose up -d mysql      # MySQL on localhost:3306 (tables created from init.sql)
npm install
npm run simulate                # terminal 1: backfills 12h of data, then writes a new window every 10s
npm start                       # terminal 2: dashboard at http://localhost:3000
```

DB settings default to your compose file (`root` / `rootpassword` / `fleet_surge` on `127.0.0.1:3306`).
Override with env vars: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `PORT`.

## How it maps to your schema

- **Active Drivers / Ride Requests / Avg Surge** = sum / sum / mean of each zone's latest window.
  The green/red % is the change versus the window N minutes earlier (N = selected range).
- **Surge Trend** = average `surge_multiplier` across zones, bucketed by the selected range
  (1m -> last 12 min, 5m -> 1 h, 15m -> 3 h, 1h -> 12 h). Dashed line = 1.5x alert threshold.
- **Surge Alerts** = rows in `surge_alerts` in the last hour; **Recent Alerts** = newest 5.
- Surge colours: `< 1.2` normal, `1.2 - 1.49` moderate, `>= 1.5` high.

## Notes

- The heatmap needs coordinates per zone. `zones` has no lat/lng, so they live in `ZONE_COORDS`
  at the top of `app.js`. Add an entry whenever you add a zone.
- Map tiles, Leaflet, leaflet.heat and Chart.js load from CDNs, so the browser needs internet access.
- When your Kafka consumer writes to the same tables, stop `simulate.js`; the dashboard needs no changes.
