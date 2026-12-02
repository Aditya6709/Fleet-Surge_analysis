// Fills zone_window_metrics + surge_alerts with realistic, continuously moving data.
// Replace this with your Kafka consumer when your real pipeline is ready.
const mysql = require('mysql2/promise');

const THRESHOLD = 1.5;
const LIVE_WINDOW_SEC = 10;
const HISTORY_HOURS = 12;

const pool = mysql.createPool({
  host: process.env.DB_HOST || '127.0.0.1',
  port: Number(process.env.DB_PORT || 3306),
  user: process.env.DB_USER || 'root',
  password: process.env.DB_PASSWORD || 'rootpassword',
  database: process.env.DB_NAME || 'fleet_surge',
  timezone: 'Z',
});

// base drivers / base demand per zone, plus a phase so zones peak at different times
const ZONES = {
  CP_DELHI:       { drivers: 520, demand: 640, phase: 0.0 },
  SAKET:          { drivers: 380, demand: 420, phase: 1.7 },
  NOIDA_18:       { drivers: 450, demand: 470, phase: 3.1 },
  GURUGRAM_CYBER: { drivers: 600, demand: 780, phase: 4.6 },
};

const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));
const fmt = (d) => d.toISOString().slice(0, 19).replace('T', ' ');
const rnd = (amp) => (Math.random() * 2 - 1) * amp;

function metricsAt(cfg, tMs) {
  const wave = Math.sin((tMs / 60000) / 7 + cfg.phase) + 0.4 * Math.sin((tMs / 60000) / 2.3 + cfg.phase * 2);
  const requests = Math.round(cfg.demand * (1 + 0.28 * wave + rnd(0.03)));
  const drivers = Math.round(cfg.drivers * (1 + 0.06 * Math.sin((tMs / 60000) / 11 + cfg.phase) + rnd(0.02)));
  const ratio = requests / drivers;
  const surge = Math.round(clamp(1 + (ratio - 0.95) * 1.6, 1, 3) * 100) / 100;
  return { drivers, requests, surge };
}

async function backfill() {
  const now = Date.now();
  const end = Math.floor(now / 60000) * 60000;
  const start = end - HISTORY_HOURS * 3600 * 1000;
  const metricRows = [];
  const alertRows = [];
  const last = {};

  for (let t = start; t < end; t += 60000) {
    for (const [zoneId, cfg] of Object.entries(ZONES)) {
      const m = metricsAt(cfg, t);
      metricRows.push([zoneId, fmt(new Date(t)), fmt(new Date(t + 60000)), m.drivers, m.requests, m.surge]);
      if (m.surge >= THRESHOLD && (last[zoneId] ?? 1) < THRESHOLD) {
        alertRows.push([zoneId, fmt(new Date(t)), m.surge, fmt(new Date(t))]);
      }
      last[zoneId] = m.surge;
    }
  }

  for (let i = 0; i < metricRows.length; i += 1000) {
    await pool.query(
      `INSERT IGNORE INTO zone_window_metrics
       (zone_id, window_start, window_end, active_drivers, ride_requests, surge_multiplier) VALUES ?`,
      [metricRows.slice(i, i + 1000)]
    );
  }
  if (alertRows.length) {
    await pool.query(
      `INSERT INTO surge_alerts (zone_id, window_start, surge_multiplier, triggered_at) VALUES ?`,
      [alertRows]
    );
  }
  console.log(`Backfilled ${metricRows.length} windows and ${alertRows.length} alerts (${HISTORY_HOURS}h)`);
  return last;
}

async function main() {
  const lastSurge = await backfill();

  const tick = async () => {
    const now = Date.now();
    const ws = Math.floor(now / (LIVE_WINDOW_SEC * 1000)) * LIVE_WINDOW_SEC * 1000;
    for (const [zoneId, cfg] of Object.entries(ZONES)) {
      const m = metricsAt(cfg, now);
      await pool.query(
        `INSERT INTO zone_window_metrics
           (zone_id, window_start, window_end, active_drivers, ride_requests, surge_multiplier)
         VALUES (?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE active_drivers = VALUES(active_drivers),
           ride_requests = VALUES(ride_requests), surge_multiplier = VALUES(surge_multiplier)`,
        [zoneId, fmt(new Date(ws)), fmt(new Date(ws + LIVE_WINDOW_SEC * 1000)), m.drivers, m.requests, m.surge]
      );
      if (m.surge >= THRESHOLD && (lastSurge[zoneId] ?? 1) < THRESHOLD) {
        await pool.query(
          `INSERT INTO surge_alerts (zone_id, window_start, surge_multiplier) VALUES (?, ?, ?)`,
          [zoneId, fmt(new Date(ws)), m.surge]
        );
        console.log(`ALERT ${zoneId} surge ${m.surge}x`);
      }
      lastSurge[zoneId] = m.surge;
    }
  };

  await tick();
  setInterval(() => tick().catch((e) => console.error(e.message)), LIVE_WINDOW_SEC * 1000);
  console.log(`Simulating live data every ${LIVE_WINDOW_SEC}s. Ctrl+C to stop.`);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
