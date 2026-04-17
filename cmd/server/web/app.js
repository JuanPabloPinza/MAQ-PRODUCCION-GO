const liveRows = document.getElementById('liveRows');
const analysisRows = document.getElementById('analysisRows');
const statusLive = document.getElementById('statusLive');
const statusAnalysis = document.getElementById('statusAnalysis');
const statusReset = document.getElementById('statusReset');
const dayInput = document.getElementById('day');

let liveTimer = null;
let analysisTimer = null;

const LIVE_INTERVAL = 2000;      // 2s — datos en vivo
const ANALYSIS_INTERVAL = 30000; // 30s — análisis por horas

function setText(el, text, ok = true) {
  el.textContent = text;
  el.style.color = ok ? '#14532d' : '#991b1b';
}

async function fetchJson(url, options) {
  const res = await fetch(url, options);
  const data = await res.json();
  if (!res.ok) {
    throw new Error(data.error || data.message || 'Error');
  }
  return data;
}

function trendLabel(trend) {
  if (trend === 'PARO') return 'Parada';
  if (trend === 'PRODUCIENDO') return 'Produciendo';
  return 'Sin referencia';
}

function renderLive(values) {
  liveRows.innerHTML = values.map((v) =>
    '<tr>' +
      '<td>' + v.name + '</td>' +
      '<td>D' + v.address + '</td>' +
      '<td>' + v.type + '</td>' +
      '<td>' + v.value + '</td>' +
    '</tr>'
  ).join('');
}

async function loadLive() {
  try {
    const data = await fetchJson('/api/lecturas');
    renderLive(data.values);
    setText(statusLive, 'PLC ' + data.plc.ip + ':' + data.plc.port + ' | ' + new Date(data.timestamp).toLocaleString(), true);
  } catch (err) {
    setText(statusLive, 'Error lectura: ' + err.message, false);
  }
}

async function loadAnalysis() {
  const q = new URLSearchParams();
  if (dayInput.value) q.set('day', dayInput.value);

  try {
    const data = await fetchJson('/api/analysis-day-table?' + q.toString());
    analysisRows.innerHTML = '';

    if (data.noData) {
      setText(statusAnalysis, 'Sin datos para ese dia', true);
      return;
    }

    analysisRows.innerHTML = data.rows.map((r) =>
      '<tr>' +
        '<td>' + r.hour + '</td>' +
        '<td>' + r.machine + '</td>' +
        '<td>' + r.avgSpeed + ' ' + r.unit + '/s</td>' +
        '<td>' + r.productionInHour + ' ' + r.unit + '</td>' +
        '<td>' + r.stoppedSeconds + ' s</td>' +
        '<td>' + trendLabel(r.trend) + '</td>' +
      '</tr>'
    ).join('');

    setText(statusAnalysis, 'Filas: ' + data.rows.length + ' | Dia: ' + data.day, true);
  } catch (err) {
    analysisRows.innerHTML = '';
    setText(statusAnalysis, 'Error analisis: ' + err.message, false);
  }
}

function startAuto() {
  stopAuto();
  loadLive();
  loadAnalysis();
  liveTimer = setInterval(loadLive, LIVE_INTERVAL);
  analysisTimer = setInterval(loadAnalysis, ANALYSIS_INTERVAL);
}

function stopAuto() {
  if (liveTimer) { clearInterval(liveTimer); liveTimer = null; }
  if (analysisTimer) { clearInterval(analysisTimer); analysisTimer = null; }
}

async function resetMachine(id) {
  try {
    const data = await fetchJson('/api/pulsos/' + id + '/reset', { method: 'POST' });
    setText(statusReset, data.message || 'Reset aplicado', true);
    loadLive();
    loadAnalysis();
  } catch (err) {
    setText(statusReset, 'Error reset: ' + err.message, false);
  }
}

function showModal() {
  document.getElementById('resetModal').style.display = 'flex';
}
function hideModal() {
  document.getElementById('resetModal').style.display = 'none';
}

async function fullReset() {
  hideModal();
  setText(statusReset, 'Ejecutando reset completo...', true);
  try {
    const data = await fetchJson('/api/full-reset', { method: 'POST' });
    setText(statusReset, data.message || 'Reset completo exitoso', true);
    analysisRows.innerHTML = '';
    setText(statusAnalysis, 'DB limpia, esperando nuevos datos...', true);
    loadLive();
  } catch (err) {
    setText(statusReset, 'Error reset completo: ' + err.message, false);
  }
}

window.addEventListener('error', (event) => {
  setText(statusLive, 'JS error: ' + event.message + ' (' + event.filename + ':' + event.lineno + ')', false);
});

document.getElementById('btnRefresh').onclick = () => { loadLive(); loadAnalysis(); };
document.getElementById('btnAnalyze').onclick = loadAnalysis;
document.getElementById('btnFullReset').onclick = showModal;
document.getElementById('modalCancel').onclick = hideModal;
document.getElementById('modalConfirm').onclick = fullReset;

document.querySelectorAll('[data-reset-id]').forEach((btn) => {
  btn.addEventListener('click', () => resetMachine(btn.getAttribute('data-reset-id')));
});

document.getElementById('auto').onchange = (e) => {
  if (e.target.checked) {
    startAuto();
  } else {
    stopAuto();
  }
};

const now = new Date();
dayInput.value = now.toISOString().slice(0, 10);

startAuto();
