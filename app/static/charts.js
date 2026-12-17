// Shared chart helpers (ECharts). Palette: reference data-viz palette, light mode.
const C = {
  ink: '#191919', ink2: '#666666', grid: '#e7e7e7', axis: '#c2c2c2', surface: '#ffffff',
  s1: '#257de0', s2: '#f47230', s3: '#00b894',
  seq: ['#cce3fd', '#9dc8f7', '#6aabf1', '#338ced', '#2370cd', '#1757ac', '#0e3d7e'],
  shade: 'rgba(37,125,224,0.07)', font: 'system-ui, -apple-system, "Segoe UI", sans-serif',
};

function el(tag, attrs = {}, text) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (text !== undefined) e.textContent = text;
  return e;
}

async function getJSON(url) {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`${r.status} ${url}`);
  return r.json();
}

function makeChart(id) {
  const node = document.getElementById(id);
  const ch = echarts.init(node, null, { renderer: 'canvas' });
  window.addEventListener('resize', () => ch.resize());
  return ch;
}

function emptyChart(ch, msg) {
  ch.clear();
  ch.setOption({ title: { text: msg, left: 'center', top: 'middle', textStyle: { color: C.ink2, fontSize: 13, fontWeight: 400, fontFamily: C.font } } });
}

const axisCommon = {
  axisLine: { lineStyle: { color: C.axis } }, axisTick: { lineStyle: { color: C.axis } },
  axisLabel: { color: C.ink2, fontFamily: C.font, fontSize: 11 },
  splitLine: { lineStyle: { color: C.grid } },
  nameTextStyle: { color: C.ink2, fontFamily: C.font, fontSize: 11 },
};

const tooltipCommon = {
  backgroundColor: '#ffffff', borderColor: 'rgba(11,11,11,0.12)', borderWidth: 1, padding: [6, 9],
  textStyle: { color: C.ink, fontFamily: C.font, fontSize: 12 }, extraCssText: 'box-shadow:0 2px 8px rgba(0,0,0,.08);border-radius:8px;',
};

function fmt(v, d = 2) { return v === null || v === undefined ? '–' : Number(v).toFixed(d); }

// Tooltip rows built with values first, series name second (values lead, labels follow)
function tipRows(title, items) {
  const box = el('div');
  box.appendChild(el('div', { style: `color:${C.ink2};font-size:11px;margin-bottom:3px` }, title));
  for (const it of items) {
    const row = el('div', { style: 'display:flex;align-items:center;gap:6px;line-height:1.5' });
    row.appendChild(el('span', { style: `display:inline-block;width:12px;height:2px;background:${it.color}` }));
    row.appendChild(el('b', {}, it.value));
    row.appendChild(el('span', { style: `color:${C.ink2}` }, it.name));
    box.appendChild(row);
  }
  return box;
}

// Hydrograph: logger line + manual points, optional growing-season band and threshold line.
function drawHydrograph(ch, data, opt) {
  const m = opt.measure;                       // 'dtw' | 'wle'
  const logger = data.logger.map(r => [r.t, r[m]]);
  const manual = data.manual.filter(r => r[m] !== null).map(r => [r.t, r[m]]);
  if (!logger.length && !manual.length) return emptyChart(ch, 'No readings for this station in the selected period');
  const series = [];
  const band = (opt.season && opt.season.start) ? [[{ xAxis: opt.season.start, itemStyle: { color: C.shade } }, { xAxis: opt.season.end }]] : [];
  const lines = [];
  if (m === 'dtw') lines.push({ yAxis: 0.3048, label: { formatter: '30 cm saturation threshold', position: 'insideEndTop', color: C.ink2, fontSize: 11 },
                                lineStyle: { color: C.ink2, type: 'dashed', width: 1 } },
                              { yAxis: 0, label: { formatter: 'land surface', position: 'insideStartTop', color: C.ink2, fontSize: 11 },
                                lineStyle: { color: C.axis, type: 'solid', width: 1 } });
  series.push({
    name: data.daily ? 'Logger (daily mean)' : 'Logger', type: 'line', data: logger, showSymbol: false, sampling: 'lttb',
    lineStyle: { width: 1.5, color: C.s1 }, itemStyle: { color: C.s1 }, connectNulls: false,
    markArea: band.length ? { silent: true, data: band, label: { show: true, position: 'insideTop', color: C.ink2, fontSize: 11, formatter: 'growing season' } } : undefined,
    markLine: lines.length ? { silent: true, symbol: 'none', data: lines } : undefined,
  });
  series.push({ name: 'Manual reading', type: 'scatter', data: manual, symbolSize: 8,
    itemStyle: { color: C.s2, borderColor: '#fff', borderWidth: 2 } });
  ch.setOption({
    animation: false, grid: { left: 58, right: 18, top: 34, bottom: 62 },
    legend: { top: 0, left: 0, textStyle: { color: C.ink2, fontFamily: C.font, fontSize: 12 }, itemWidth: 16, itemHeight: 8 },
    tooltip: { ...tooltipCommon, trigger: 'axis', axisPointer: { type: 'line', lineStyle: { color: C.axis } },
      formatter: ps => tipRows(ps[0].axisValueLabel, ps.filter(p => p.value[1] !== null).map(p => ({
        color: p.color, value: `${fmt(p.value[1], 3)} m`, name: p.seriesName }))) },
    xAxis: { type: 'time', ...axisCommon, splitLine: { show: false }, min: opt.min, max: opt.max },
    yAxis: { type: 'value', inverse: m === 'dtw', scale: m === 'wle', ...axisCommon,
      max: m === 'dtw' ? (v => Math.ceil(Math.max(v.max, 0.4) * 10) / 10) : undefined, min: m === 'dtw' ? (v => Math.floor(Math.min(v.min, -0.05) * 10) / 10) : undefined,
      name: m === 'dtw' ? 'Depth to water (m below land surface)' : 'Water-level elevation (m)', nameLocation: 'middle', nameGap: 44 },
    dataZoom: [{ type: 'inside' }, { type: 'slider', height: 18, bottom: 8, borderColor: C.grid, textStyle: { color: C.ink2, fontSize: 10 } }],
    series,
  }, true);
}
