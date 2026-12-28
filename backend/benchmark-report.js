import { readFileSync, writeFileSync } from 'node:fs';
const sizes = [1, 2, 4, 8];
const records = sizes.map((n) => JSON.parse(readFileSync('benchmarks/workers-' + n + '.json', 'utf8')));
const base = records[0];
const rows = [];
const median = (ns) => ns.sort((a, b) => a - b)[Math.floor(ns.length / 2)];
for (const [index, r] of records.entries()) {
  if (
    r.workers !== sizes[index] ||
    r.datasetId !== base.datasetId ||
    r.rows !== base.rows ||
    r.partitions !== base.partitions ||
    r.executorCores !== base.executorCores ||
    r.executorMemory !== base.executorMemory ||
    JSON.stringify(r.tasks) !== JSON.stringify(base.tasks)
  )
    throw Error('Configurations must use the same dataset, task parameters and executor settings.');
  for (const t of r.tasks) {
    const runs = r.runs.filter((x) => x.task === t.name);
    if (
      runs.length !== 3 ||
      new Set(runs.map((x) => x.trial)).size !== 3 ||
      runs.some((x) => !Number.isFinite(x.sparkMs) || x.sparkMs <= 0)
    )
      throw Error(
        'Three valid measured runs are required for ' + t.name + ' at ' + r.workers + ' workers.'
      );
    const seconds = median(runs.map((x) => x.sparkMs)) / 1000;
    const baseline =
      r.workers === 1 ? seconds : rows.find((x) => x.task === t.name && x.workers === 1).medianSeconds;
    const speedup = baseline / seconds;
    rows.push({
      task: t.name,
      workers: r.workers,
      trial1: runs[0].sparkMs / 1000,
      trial2: runs[1].sparkMs / 1000,
      trial3: runs[2].sparkMs / 1000,
      medianSeconds: seconds,
      speedup,
      efficiencyPercent: (speedup / r.workers) * 100,
    });
  }
}
const keys = Object.keys(rows[0]);
const render = (v) => (typeof v === 'number' ? v.toFixed(3) : String(v));
writeFileSync(
  'benchmarks/report.csv',
  keys.join(',') + '\n' + rows.map((r) => keys.map((k) => render(r[k])).join(',')).join('\n') + '\n'
);
const max = Math.max(...rows.map((r) => r.medianSeconds));
const escape = (s) =>
  String(s).replace(
    /[&<>"']/g,
    (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]
  );
writeFileSync(
  'benchmarks/report.html',
  '<!doctype html><html><meta charset="utf-8"><title>EMR performance</title><style>body{font:16px system-ui;max-width:1000px;margin:40px auto;padding:0 20px}table{border-collapse:collapse;width:100%}td,th{padding:10px;border:1px solid #aaa;text-align:right}td:first-child,th:first-child{text-align:left}.chart{display:grid;grid-template-columns:200px 1fr 90px;align-items:center;gap:10px;margin:8px 0}.bar{height:24px;background:#227c85}h2{margin-top:32px}</style><h1>Measured Spark performance</h1><p>Dataset: ' +
    escape(base.filename) +
    ' · ' +
    base.rows +
    ' rows · ' +
    (base.sizeBytes ?? 'unknown') +
    ' bytes · ' +
    base.partitions +
    ' partitions. Median of three Spark execution times (seconds); excludes cluster provisioning and Spark startup.</p><table><thead><tr>' +
    keys.map((k) => '<th>' + escape(k) + '</th>').join('') +
    '</tr></thead><tbody>' +
    rows
      .map((r) => '<tr>' + keys.map((k) => '<td>' + escape(render(r[k])) + '</td>').join('') + '</tr>')
      .join('') +
    '</tbody></table><h2>Median execution time by worker count</h2>' +
    rows
      .map(
        (r) =>
          '<div class="chart"><span>' +
          escape(r.task) +
          ' · ' +
          r.workers +
          '</span><div class="bar" style="width:' +
          (r.medianSeconds / max) * 100 +
          '%"></div><span>' +
          r.medianSeconds.toFixed(2) +
          ' s</span></div>'
      )
      .join('') +
    '<p>Speedup = 1-worker median / measured median. Efficiency = speedup / workers × 100%.</p></html>'
);
console.log('Saved benchmarks/report.csv and benchmarks/report.html');
