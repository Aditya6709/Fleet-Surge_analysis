const express = require('express');
const mysql = require('mysql2/promise');
const path = require('path');

const PORT = Number(process.env.PORT || 3000);
const THRESHOLD = 1.5;
const RANGES = { '1m': 1, '5m': 5, '15m': 15, '1h': 60 };

const pool = mysql.createPool({
  host: process.env.DB_HOST || '127.0.0.1',
  port: Number(process.env.DB_PORT || 3306),
  user: process.env.DB_USER || 'root',
  password: process.env.DB_PASSWORD || 'rootpassword',
  database: process.env.DB_NAME || 'fleet_surge',
  waitForConnections: true,
  connectionLimit: 10,
  dateStrings: true, // return DATETIME as plain strings, no timezone surprises
});

// Latest window per zone
const LATEST_SQL = `
  SELECT m.zone_id, z.zone_name, m.window_start,
         m.active_drivers, m.ride_requests, m.surge_multiplier
  FROM zone_window_metrics m
  JOIN zones z ON z.zone_id = m.zone_id
  JOIN (SELECT zone_id, MAX(window_start) AS ws
        FROM zone_window_metrics GROUP BY zone_id) l
    ON l.zone_id = m.zone_id AND l.ws = m.window_start
  ORDER BY m.surge_multiplier DESC`;

// The window per zone from ~N minutes before the newest data (for % deltas)
const PREV_SQL = `
  SELECT m.zone_id, m.active_drivers, m.ride_requests, m.surge_multiplier
  FROM zone_window_metrics m
  JOIN (SELECT zone_id, MAX(window_start) AS ws
        FROM zone_window_metrics
        WHERE window_start <= (SELECT MAX(window_start) FROM zone_window_metrics) - INTERVAL ? MINUTE
        GROUP BY zone_id) p
    ON p.zone_id = m.zone_id AND p.ws = m.window_start`;

// Avg surge across all zones, bucketed
const TREND_SQL = `
  SELECT FROM_UNIXTIME(CAST(FLOOR(UNIX_TIMESTAMP(window_start) / ?) * ? AS UNSIGNED)) AS bucket,
         ROUND(AVG(surge_multiplier), 3) AS avg_surge
  FROM zone_window_metrics
  WHERE window_start > (SELECT MAX(window_start) FROM zone_window_metrics) - INTERVAL ? MINUTE
  GROUP BY bucket
  ORDER BY bucket`;

const ALERTS_SQL = `
  SELECT a.id, a.zone_id, z.zone_name, a.surge_multiplier, a.triggered_at,
         TIMESTAMPDIFF(SECOND, a.triggered_at, NOW()) AS seconds_ago
  FROM surge_alerts a
  JOIN zones z ON z.zone_id = a.zone_id
  ORDER BY a.triggered_at DESC, a.id DESC
  LIMIT 5`;

const ALERT_COUNT_SQL = `
  SELECT COUNT(*) AS c FROM surge_alerts
  WHERE triggered_at >= NOW() - INTERVAL 1 HOUR`;

const pct = (cur, prev) =>
  prev && prev !== 0 ? Math.round(((cur - prev) / prev) * 1000) / 10 : null;

const app = express();

app.get('/api/dashboard', async (req, res) => {
  const key = RANGES[req.query.range] ? req.query.range : '1m';
  const mins = RANGES[key];

  try {
    const [[latest], [prev], [trend], [alerts], [[count]]] = await Promise.all([
      pool.query(LATEST_SQL),
      pool.query(PREV_SQL, [mins]),
      pool.query(TREND_SQL, [mins * 60, mins * 60, mins * 12]),
      pool.query(ALERTS_SQL),
      pool.query(ALERT_COUNT_SQL),
    ]);

    const prevByZone = Object.fromEntries(prev.map((p) => [p.zone_id, p]));

    const zones = latest.map((r) => ({
      id: r.zone_id,
      name: r.zone_name,
      drivers: r.active_drivers,
      requests: r.ride_requests,
      surge: Number(r.surge_multiplier),
    }));

    const sum = (arr, f) => arr.reduce((s, x) => s + f(x), 0);
    const avg = (arr, f) => (arr.length ? sum(arr, f) / arr.length : 0);

    const curDrivers = sum(zones, (z) => z.drivers);
    const curRequests = sum(zones, (z) => z.requests);
    const curSurge = avg(zones, (z) => z.surge);

    const prevRows = zones.map((z) => prevByZone[z.id]).filter(Boolean);
    const hasPrev = prevRows.length > 0;
    const prevDrivers = sum(prevRows, (p) => p.active_drivers);
    const prevRequests = sum(prevRows, (p) => p.ride_requests);
    const prevSurge = avg(prevRows, (p) => Number(p.surge_multiplier));

    res.json({
      updatedAt: new Date().toISOString(),
      range: key,
      threshold: THRESHOLD,
      kpis: {
        drivers: { value: curDrivers, delta: hasPrev ? pct(curDrivers, prevDrivers) : null },
        requests: { value: curRequests, delta: hasPrev ? pct(curRequests, prevRequests) : null },
        avgSurge: { value: Math.round(curSurge * 100) / 100, delta: hasPrev ? pct(curSurge, prevSurge) : null },
        alerts: { value: Number(count.c) },
      },
      zones,
      trend: {
        labels: trend.map((t) => String(t.bucket).slice(11, 16)),
        values: trend.map((t) => Number(t.avg_surge)),
      },
      alerts: alerts.map((a) => ({
        id: a.id,
        zone: a.zone_name,
        surge: Number(a.surge_multiplier),
        secondsAgo: Math.max(0, Number(a.seconds_ago)),
      })),
    });
  } catch (err) {
    console.error('DB error:', err.message);
    res.status(500).json({ error: 'Database query failed', detail: err.message });
  }
});

// Static files (explicit list so server.js / package.json are never exposed)
const send = (file) => (req, res) => res.sendFile(path.join(__dirname, file));
app.get('/', send('index.html'));
app.get('/style.css', send('style.css'));
app.get('/app.js', send('app.js'));

app.listen(PORT, () => {
  console.log(`Fleet Surge Dashboard -> http://localhost:${PORT}`);
});
