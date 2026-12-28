import { mkdirSync, writeFileSync, existsSync } from 'node:fs';
import { readDataset, checkId } from './src/storage.js';
import { clusterId, submitJob, waitForJob, workerCount } from './src/jobs.js';
const [id, sizeArg] = process.argv.slice(2);
const workers = Number(sizeArg);
if (!id || ![1, 2, 4, 8].includes(workers))
  throw Error('Usage: npm run benchmark -- <dataset-id> <1|2|4|8>');
const dataset = await readDataset(checkId(id));
if (!dataset.profile || dataset.profile.rowCount < 1000000)
  throw Error('Use the same profiled benchmark CSV with at least 1 million rows.');
const tasks = [
  { name: 'Group and sum', options: { kind: 'group', groupBy: 'region', sumColumn: 'revenue' } },
  { name: 'K-means clustering', options: { kind: 'clustering', features: ['units', 'price'], k: 4 } },
];
const partitions = 64;
const path = 'benchmarks/workers-' + workers + '.json';
mkdirSync('benchmarks', { recursive: true });
if (existsSync(path)) throw Error(path + ' already exists. Move it to a backup before rerunning.');
const record = {
  datasetId: id,
  filename: dataset.filename,
  rows: dataset.profile.rowCount,
  sizeBytes: dataset.sizeBytes,
  clusterId: clusterId(),
  workers,
  partitions,
  executorCores: 3,
  executorMemory: '6g',
  tasks,
  runs: [],
};
function save() {
  writeFileSync(path, JSON.stringify(record, null, 2) + '\n');
}
async function verify() {
  const actual = await workerCount();
  if (actual !== workers)
    throw Error(
      'Expected ' +
        workers +
        ' running CORE/TASK workers but found ' +
        actual +
        '. Wait for resize to complete.'
    );
}
await verify();
for (const task of tasks) {
  for (let trial = 1; trial <= 3; trial++) {
    await verify();
    console.log('Submitting', task.name, 'workers=' + workers, 'trial=' + trial);
    const submitted = await submitJob(
      dataset,
      task.options,
      'Benchmark: ' + task.name,
      partitions,
      workers
    );
    const job = await waitForJob(submitted.id, 5000);
    await verify();
    if (job.status !== 'completed') throw Error(job.error || 'Benchmark failed.');
    record.runs.push({
      task: task.name,
      trial,
      jobId: job.id,
      stepId: job.stepId,
      sparkMs: job.result.elapsedMs,
      stepMs: new Date(job.completedAt) - new Date(job.startedAt),
      startedAt: job.startedAt,
      completedAt: job.completedAt,
    });
    save();
    console.log('Spark', job.result.elapsedMs, 'ms');
  }
}
