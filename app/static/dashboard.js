(async function () {
  const { site, year } = window.DASH;
  const hydro = makeChart('hydro'), gauge = makeChart('gaugechart'), precip = makeChart('precip'), comp = makeChart('comp');
  let measure = 'dtw';
  const opts = await getJSON(`/api/site/${site}/options?year=${year}`);
  const [w0, w1] = opts.window;
  const gs87 = opts.growing_season.find(g => g.method === '1987_MRCC_28F_MEDIAN');
  const season = gs87 ? { start: gs87.start_date, end: gs87.end_date } : null;

  // ---------------- hydrograph
  const wellSel = document.getElementById('well');
  for (const w of opts.wells) wellSel.appendChild(el('option', { value: w.station_key }, w.location_group && w.location_group !== w.station_code ? `${w.station_code} (${w.location_group})` : w.station_code));
  async function loadHydro() {
    if (!opts.wells.length) { emptyChart(hydro, 'No logger records at wells in this monitoring year'); return; }
    const st = wellSel.value;
    const url = `/api/hydrograph?station=${st}&start=${w0}&end=${w1}`;
    document.getElementById('hydro-csv').href = url + '&format=csv';
    hydro.showLoading({ text: '', color: C.s1 });
    const data = await getJSON(url);
    hydro.hideLoading();
    drawHydrograph(hydro, data, { measure, season, min: w0, max: w1 + ' 23:59' });
  }
  wellSel.addEventListener('change', loadHydro);
  document.querySelectorAll('[data-measure]').forEach(b => b.addEventListener('click', () => {
    measure = b.dataset.measure;
    document.querySelectorAll('[data-measure]').forEach(x => x.setAttribute('aria-pressed', String(x === b)));
    loadHydro();
  }));
  loadHydro();

  // ---------------- criteria table (Y/N per location, with the published value for 2026)
  (async () => {
    const box = document.getElementById('crit');
    const url = `/api/criteria?site=${site}&year=${year}`;
    document.getElementById('crit-csv').href = url + '&format=csv';
    const d = await getJSON(url);
    if (!d.rows.length) { box.appendChild(el('p', { class: 'empty' }, opts.growing_season.length ? 'No shallow-well logger records in this growing season.' : 'Growing-season dates for this site and year are not loaded.')); return; }
    const crits = [['1987_5PCT', '>5% of growing season'], ['1987_12_5PCT', '>12.5%'], ['2010_14DAYS', '14+ consecutive days']];
    const need = Object.fromEntries(d.needed.map(n => [n.criterion_code, n.days_needed]));
    const byLoc = new Map();
    for (const r of d.rows) { if (!byLoc.has(r.location_id)) byLoc.set(r.location_id, {}); byLoc.get(r.location_id)[r.criterion_code] = r; }
    const t = el('table'); const th = el('thead'); const hr = el('tr');
    hr.appendChild(el('th', {}, 'Location'));
    for (const [c, lab] of crits) { const h = el('th', { class: 'num' }); h.appendChild(document.createTextNode(lab)); if (need[c]) { h.appendChild(el('br')); h.appendChild(el('span', { class: 'muted', style: 'font-weight:400' }, `≥ ${need[c]} days`)); } hr.appendChild(h); }
    th.appendChild(hr); t.appendChild(th);
    const tb = el('tbody'); let agree = 0, differ = 0;
    for (const [loc, cs] of byLoc) {
      const tr = el('tr'); tr.appendChild(el('td', {}, loc));
      for (const [c] of crits) {
        const r = cs[c]; const td = el('td', { class: 'num', style: 'white-space:nowrap' });
        if (r) {
          const yn = r.meets_criterion ? 'Y' : 'N';
          const s = el('span', { class: r.meets_criterion ? 'pill yes' : 'pill', title: `longest run ${r.longest_run_days} days` }, `${yn} · ${r.longest_run_days} d`);
          td.appendChild(s);
          if (r.result === 'agrees') { td.appendChild(el('span', { class: 'ok', title: `report: ${r.published}` }, ' ✓')); agree++; }
          else if (r.result === 'differs') { td.appendChild(el('span', { class: 'bad', title: `report: ${r.published}` }, ` ≠ ${r.published}`)); differ++; }
        } else td.appendChild(el('span', { class: 'muted' }, '–'));
        tr.appendChild(td);
      }
      tb.appendChild(tr);
    }
    t.appendChild(tb); box.appendChild(t);
    const n = el('p', { class: 'note' });
    n.textContent = 'Cell: Y/N and the longest continuous saturated run in the growing season. ' +
      (agree + differ ? `Against the published report: ✓ agrees (${agree}), ≠ differs (${differ}, the published value follows).` : 'No published table to compare for this year.');
    box.appendChild(n);
  })();

  // ---------------- surface-water gauge
  const gSel = document.getElementById('gauge');
  for (const g of opts.gauges) gSel.appendChild(el('option', { value: g.station_key }, g.station_code));
  async function loadGauge() {
    const tbox = document.getElementById('gauge-table'); tbox.replaceChildren();
    if (!opts.gauges.length) { emptyChart(gauge, 'No gauge records in this monitoring year'); return; }
    const url = `/api/gauge?station=${gSel.value}&year=${year}`;
    document.getElementById('gauge-csv').href = url + '&format=csv';
    const d = await getJSON(url);
    const names = { '1987_5PCT': '>5%', '1987_12_5PCT': '>12.5%', '2010_14DAYS': '14 days' };
    const dashes = { '1987_5PCT': 'dashed', '1987_12_5PCT': 'dotted', '2010_14DAYS': [8, 3, 2, 3] };
    gauge.setOption({
      animation: false, grid: { left: 62, right: 16, top: 24, bottom: 34 },
      legend: { show: false },
      tooltip: { ...tooltipCommon, trigger: 'axis', axisPointer: { type: 'line', lineStyle: { color: C.axis } },
        formatter: ps => tipRows(ps[0].axisValueLabel, ps.filter(p => p.value[1] !== null).map(p => ({ color: p.color, value: `${fmt(p.value[1], 2)} m`, name: p.seriesName }))) },
      xAxis: { type: 'time', ...axisCommon, splitLine: { show: false }, min: w0, max: w1 },
      yAxis: { type: 'value', scale: true, ...axisCommon, name: 'Elevation (m)', nameLocation: 'middle', nameGap: 46 },
      series: [
        { name: 'Daily minimum', type: 'line', showSymbol: false, data: d.series.map(r => [r.t, r.wle_min]), lineStyle: { width: 1.5, color: C.s1 }, itemStyle: { color: C.s1 },
          markArea: season ? { silent: true, data: [[{ xAxis: season.start, itemStyle: { color: C.shade } }, { xAxis: season.end }]] } : undefined,
          markLine: { silent: true, symbol: 'none', data: (() => {
            // criteria that share one elevation get one line with a combined label
            const by = new Map();
            for (const c of d.criteria.filter(c => c.elev_m !== null)) { if (!by.has(c.elev_m)) by.set(c.elev_m, []); by.get(c.elev_m).push(c.criterion_code); }
            return [...by].sort((a, b) => b[0] - a[0]).map(([e, cs], i) => ({ yAxis: e, lineStyle: { color: C.ink2, type: dashes[cs[0]], width: 1 },
              label: { formatter: cs.map(x => names[x]).join(', '), position: i % 2 ? 'insideEndBottom' : 'insideEndTop', color: C.ink2, fontSize: 11 } }));
          })() } },
        { name: 'Manual reading', type: 'scatter', symbolSize: 8, data: d.manual.map(r => [r.t, r.wle]), itemStyle: { color: C.s2, borderColor: '#fff', borderWidth: 2 } },
      ],
    }, true);
    if (!d.series.length) emptyChart(gauge, 'No logger record for this gauge in this monitoring year');
    if (d.criteria.length) {
      const t = el('table'); const h = el('tr');
      ['Criterion', 'Warehouse (m)', year === 2026 ? 'Report (m)' : ''].forEach((x, i) => h.appendChild(el('th', { class: i ? 'num' : '' }, x)));
      t.appendChild(h);
      for (const c of d.criteria) {
        const tr = el('tr');
        tr.appendChild(el('td', {}, names[c.criterion_code]));
        tr.appendChild(el('td', { class: 'num' }, c.elev_m === null ? 'n/a' : fmt(c.elev_m, 2)));
        tr.appendChild(el('td', { class: 'num' }, year === 2026 ? (c.published_m === null ? 'n/a' : fmt(c.published_m, 2)) : ''));
        t.appendChild(tr);
      }
      tbox.appendChild(t);
    }
  }
  gSel.addEventListener('change', loadGauge);
  loadGauge();

  // ---------------- precipitation
  (async () => {
    const url = `/api/precip?site=${site}&year=${year}`;
    document.getElementById('pr-csv').href = url + '&format=csv';
    const d = await getJSON(url);
    if (!d.rows.length) return emptyChart(precip, 'No on-site rain-gauge record for this site');
    if (d.year !== d.requested) {
      const n = document.getElementById('pr-note');
      n.textContent = `No rain-gauge sheets in the exports for MY${String(d.requested - 1).slice(2)}-${String(d.requested).slice(2)}; showing the latest year on record, MY${String(d.year - 1).slice(2)}-${String(d.year).slice(2)}.`;
    }
    const months = ['Sep', 'Oct', 'Nov', 'Dec', 'Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug'];
    const gauges = [...new Set(d.rows.map(r => r.station_code))];
    const colors = [C.s1, C.s2, C.s3];
    precip.setOption({
      animation: false, grid: { left: 46, right: 12, top: gauges.length > 1 ? 30 : 14, bottom: 28 },
      legend: { show: gauges.length > 1, top: 0, left: 0, textStyle: { color: C.ink2, fontSize: 12 } },
      tooltip: { ...tooltipCommon, trigger: 'item', formatter: p => tipRows(`${p.name} · ${p.seriesName}`, [{ color: p.color, value: `${fmt(p.value, 2)} in`, name: `${p.data.n} days recorded` }]) },
      xAxis: { type: 'category', data: months, ...axisCommon, splitLine: { show: false } },
      yAxis: { type: 'value', ...axisCommon, name: 'in', nameLocation: 'end' },
      series: gauges.slice(0, 3).map((g, i) => ({ name: g, type: 'bar', barMaxWidth: 26, barGap: '8%',
        itemStyle: { color: colors[i], borderRadius: [4, 4, 0, 0] },
        data: months.map((_, m) => { const r = d.rows.find(x => x.station_code === g && x.m === m + 1); return r ? { value: r.precip_in, n: r.n_days } : { value: null, n: 0 }; }),
        label: { show: gauges.length === 1, position: 'top', color: C.ink2, fontSize: 10, formatter: p => p.value ? fmt(p.value, 1) : '' } })),
    });
  })();

  // ---------------- completeness heatmap
  (async () => {
    const url = `/api/completeness?site=${site}&year=${year}`;
    document.getElementById('comp-csv').href = url + '&format=csv';
    const d = await getJSON(url);
    if (!d.rows.length) return emptyChart(comp, 'No logger records in this period');
    const stations = [...new Set(d.rows.map(r => r.station_code))];
    const node = document.getElementById('comp');
    node.style.height = Math.max(240, 90 + stations.length * 17) + 'px'; comp.resize();
    const mi = Object.fromEntries(d.months.map((m, i) => [m, i])); const si = Object.fromEntries(stations.map((s, i) => [s, i]));
    comp.setOption({
      animation: false, grid: { left: 70, right: 14, top: 8, bottom: 70 },
      tooltip: { ...tooltipCommon, formatter: p => { const r = p.data.r; return tipRows(`${r.station_code} · ${r.month}`, [{ color: C.s1, value: `${Math.round(100 * r.completeness)} %`, name: `${r.n_obs} of ${r.expected} readings` }]); } },
      xAxis: { type: 'category', data: d.months, ...axisCommon, splitLine: { show: false }, axisLabel: { ...axisCommon.axisLabel, interval: 2, rotate: 45 } },
      yAxis: { type: 'category', data: stations, inverse: true, ...axisCommon, splitLine: { show: false }, axisLabel: { ...axisCommon.axisLabel, fontSize: 10, interval: 0 } },
      visualMap: { min: 0, max: 1, calculable: false, orient: 'horizontal', left: 'center', bottom: 0, itemWidth: 10, itemHeight: 120,
        inRange: { color: C.seq }, text: ['100 %', '0 %'], textStyle: { color: C.ink2, fontSize: 11 } },
      series: [{ type: 'heatmap', data: d.rows.map(r => ({ value: [mi[r.month], si[r.station_code], r.completeness], r })),
        itemStyle: { borderColor: '#fff', borderWidth: 1 }, emphasis: { itemStyle: { borderColor: C.ink, borderWidth: 1 } } }],
    });
  })();
})();
