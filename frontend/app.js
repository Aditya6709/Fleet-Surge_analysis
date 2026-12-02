/* Fleet Surge Dashboard – front-end logic */
(() => {
  const POLL_MS = 5000;

  // Map coordinates per zone_id (your zones table has no lat/lng columns).
  // Add a line here whenever you add a zone to the DB.
  const ZONE_COORDS = {
    CP_DELHI:       [28.6315, 77.2167],
    SAKET:          [28.5245, 77.2066],
    NOIDA_18:       [28.5700, 77.3260],
    GURUGRAM_CYBER: [28.4950, 77.0890],
  };

  const state = { range: '1m', sortKey: 'surge', sortDir: -1, data: null };
  const $ = (id) => document.getElementById(id);
  const nf = new Intl.NumberFormat('en-IN');
  const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  const level = (s, threshold = 1.5) => (s >= threshold ? 'high' : s >= 1.2 ? 'moderate' : 'normal');

  /* ---------------- Map ---------------- */
  const map = L.map('map', { zoomControl: true, attributionControl: true }).setView([28.56, 77.2], 10);
  // Standard OpenStreetMap tiles: no API key needed (fine for dev / light use).
  // For heavy production traffic, switch to a keyed provider (Mapbox, MapTiler, Stadia).
  L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
    attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
    maxZoom: 19,
    className: 'osm-soft', // softened via CSS so the heatmap stands out
  }).addTo(map);
  map.fitBounds(Object.values(ZONE_COORDS), { padding: [60, 60] });

  const heat = L.heatLayer([], {
    radius: 45,
    blur: 35,
    maxZoom: 11,
    max: 1,
    gradient: { 0.2: '#22c55e', 0.5: '#facc15', 0.8: '#ef4444' },
  }).addTo(map);

  // Fixed jitter pattern so the heat blobs don't flicker between refreshes
  let seed = 7;
  const rand = () => ((seed = (seed * 16807) % 2147483647) / 2147483647);
  const JITTER = Array.from({ length: 28 }, () => {
    const a = rand() * Math.PI * 2;
    const r = Math.sqrt(rand());
    return { dx: Math.cos(a) * r * 0.05, dy: Math.sin(a) * r * 0.05, w: 1 - r * 0.75 };
  });

  const markers = {};
  function updateMap(zones) {
    const pts = [];
    zones.forEach((z) => {
      const c = ZONE_COORDS[z.id];
      if (!c) return;
      const intensity = Math.min(1, Math.max(0.12, (z.surge - 1) / 1.0));
      JITTER.forEach((j) => pts.push([c[0] + j.dy, c[1] + j.dx, intensity * j.w]));

      const icon = L.divIcon({
        className: 'zone-label',
        html: `<b>${esc(z.name)}</b><span>${z.surge.toFixed(2)}×</span>`,
        iconSize: null,
      });
      if (markers[z.id]) markers[z.id].setIcon(icon);
      else markers[z.id] = L.marker(c, { icon, interactive: false }).addTo(map);
    });
    heat.setLatLngs(pts);
  }

  /* ---------------- Chart ---------------- */
  const ctx = $('trendChart').getContext('2d');
  const trendChart = new Chart(ctx, {
    type: 'line',
    data: {
      labels: [],
      datasets: [
        {
          label: 'Avg Surge',
          data: [],
          borderColor: '#1a5cf0',
          borderWidth: 2,
          tension: 0.35,
          pointRadius: 0,
          pointHoverRadius: 4,
          fill: true,
          backgroundColor: (c) => {
            const { ctx: cx, chartArea } = c.chart;
            if (!chartArea) return 'rgba(26,92,240,.12)';
            const g = cx.createLinearGradient(0, chartArea.top, 0, chartArea.bottom);
            g.addColorStop(0, 'rgba(26,92,240,.22)');
            g.addColorStop(1, 'rgba(26,92,240,.02)');
            return g;
          },
        },
        {
          label: 'Threshold',
          data: [],
          borderColor: '#94a3b8',
          borderDash: [5, 5],
          borderWidth: 1.5,
          pointRadius: 0,
          fill: false,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: 350 },
      interaction: { mode: 'index', intersect: false },
      plugins: {
        legend: { display: false },
        tooltip: {
          filter: (i) => i.datasetIndex === 0,
          callbacks: { label: (i) => ` Avg surge: ${i.parsed.y.toFixed(2)}×` },
        },
      },
      scales: {
        x: { grid: { display: false }, ticks: { color: '#6b7280', maxTicksLimit: 6, font: { size: 11 } } },
        y: {
          suggestedMin: 1,
          suggestedMax: 2,
          grid: { color: '#eef0f5' },
          ticks: { color: '#6b7280', font: { size: 11 }, callback: (v) => v.toFixed(1) + '×' },
        },
      },
    },
  });

  function updateTrend(trend, threshold) {
    trendChart.data.labels = trend.labels;
    trendChart.data.datasets[0].data = trend.values;
    trendChart.data.datasets[1].data = trend.labels.map(() => threshold);
    trendChart.update();
  }

  /* ---------------- KPIs / table / alerts ---------------- */
  function setDelta(id, v) {
    const el = $(id);
    if (v === null || v === undefined) { el.textContent = '—'; el.className = 'delta flat'; return; }
    const up = v > 0, down = v < 0;
    el.textContent = `${up ? '↑ +' : down ? '↓ ' : ''}${v}%`;
    el.className = 'delta ' + (up ? 'up' : down ? 'down' : 'flat');
  }

  function updateKpis(k) {
    $('kDrivers').textContent = nf.format(k.drivers.value);
    $('kRequests').textContent = nf.format(k.requests.value);
    $('kSurge').textContent = k.avgSurge.value.toFixed(2) + '×';
    $('kAlerts').textContent = k.alerts.value;
    setDelta('dDrivers', k.drivers.delta);
    setDelta('dRequests', k.requests.delta);
    setDelta('dSurge', k.avgSurge.delta);
    const badge = $('navBadge');
    badge.textContent = k.alerts.value;
    badge.classList.toggle('zero', k.alerts.value === 0);
  }

  function renderTable() {
    const d = state.data;
    if (!d) return;
    const rows = [...d.zones].sort((a, b) => (a[state.sortKey] - b[state.sortKey]) * state.sortDir);
    $('zoneBody').innerHTML = rows.length
      ? rows.map((z) => {
          const lv = level(z.surge, d.threshold);
          return `<tr class="row-${lv}">
            <td>${esc(z.name)}</td>
            <td>${nf.format(z.drivers)}</td>
            <td>${nf.format(z.requests)}</td>
            <td><span class="pill ${lv}">${z.surge.toFixed(2)}×</span></td>
          </tr>`;
        }).join('')
      : '<tr><td colspan="4" class="empty">No zone data yet — start the simulator or your pipeline.</td></tr>';

    ['drivers', 'requests', 'surge'].forEach((k) => {
      const a = $('arr-' + k);
      a.classList.toggle('on', k === state.sortKey);
      a.innerHTML = k === state.sortKey && state.sortDir === 1 ? '&#9652;' : '&#9662;';
    });
  }

  const ago = (s) => (s < 60 ? `${s}s ago` : s < 3600 ? `${Math.floor(s / 60)} min ago` : s < 86400 ? `${Math.floor(s / 3600)} hr ago` : `${Math.floor(s / 86400)} d ago`);

  function renderAlerts(alerts, threshold) {
    $('alertList').innerHTML = alerts.length
      ? alerts.map((a) => `<li>
          <span class="a-icon ${a.surge >= threshold ? '' : 'moderate'}">!</span>
          <span>${esc(a.zone)} surge reached ${a.surge.toFixed(2)}×</span>
          <span class="a-time">${ago(a.secondsAgo)}</span>
        </li>`).join('')
      : '<li class="empty">No alerts</li>';
  }

  function setLive(ok, updatedAt) {
    $('livePill').classList.toggle('off', !ok);
    $('livePill').lastChild.textContent = ok ? 'Live Stream' : 'Disconnected';
    $('sideLive').textContent = ok ? 'Live' : 'Offline';
    $('sideLive').parentElement.classList.toggle('off', !ok);
    $('sideDot').classList.toggle('off', !ok);
    if (ok && updatedAt) {
      $('lastUpdated').textContent = new Date(updatedAt).toLocaleTimeString('en-IN', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    }
  }

  /* ---------------- Data loop ---------------- */
  async function refresh() {
    try {
      const res = await fetch(`/api/dashboard?range=${state.range}`, { cache: 'no-store' });
      if (!res.ok) throw new Error('HTTP ' + res.status);
      const d = await res.json();
      state.data = d;
      updateKpis(d.kpis);
      renderTable();
      updateMap(d.zones);
      updateTrend(d.trend, d.threshold);
      renderAlerts(d.alerts, d.threshold);
      setLive(true, d.updatedAt);
    } catch (err) {
      console.error('Refresh failed:', err);
      setLive(false);
    }
  }

  /* ---------------- Events ---------------- */
  $('rangeSeg').addEventListener('click', (e) => {
    const btn = e.target.closest('button[data-range]');
    if (!btn) return;
    state.range = btn.dataset.range;
    document.querySelectorAll('#rangeSeg button').forEach((b) => b.classList.toggle('active', b === btn));
    refresh();
  });

  document.querySelectorAll('th.sortable').forEach((th) =>
    th.addEventListener('click', () => {
      const k = th.dataset.sort;
      state.sortDir = state.sortKey === k ? -state.sortDir : -1;
      state.sortKey = k;
      renderTable();
    })
  );

  refresh();
  setInterval(refresh, POLL_MS);
})();