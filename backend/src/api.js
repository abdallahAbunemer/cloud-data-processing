import { randomUUID } from 'node:crypto';
import { authorize } from './auth.js';
import {
  UploadError,
  validateDataset,
  readUploadForm,
  readDatasetOperation,
  operation_names,
  select_group_columns,
  validate_operation_options,
} from './validation.js';
import { submitJob, getJob, listJobs, outputFiles } from './jobs.js';
import { readDataset, put, putJson, datasetKey, checkId, get } from './storage.js';

const headers = { 'Cache-Control': 'no-store' };
function json(value, status = 200) {
  return Response.json(value, { status, headers });
}
function respond(task) {
  return task.catch((error) => {
    if (error instanceof UploadError) return json({ error: error.message }, error.statusCode);
    if (error.name === 'NoSuchKey' || error.$metadata?.httpStatusCode === 404)
      return json({ error: 'The requested cloud record was not found.' }, 404);
    console.error('AWS request failed:', error.name, error.message);
    return json(
      {
        error:
          'AWS request failed. Check the configured bucket, AWS credentials, cluster and permissions.',
      },
      502
    );
  });
}
export function getJobs(request) {
  const denied = authorize(request);
  if (denied) return denied;
  return respond(listJobs().then((jobs) => json({ jobs })));
}
export function getSavedDataset(request, { params }) {
  const denied = authorize(request);
  if (denied) return denied;
  return respond(
    (async () => {
      const { datasetId } = await params;
      const dataset = await readDataset(checkId(datasetId));
      if (!dataset.profile) throw new UploadError(409, 'Dataset profiling has not finished.');
      return json(dataset);
    })()
  );
}
export function postDataset(request) {
  const denied = authorize(request);
  if (denied) return denied;
  return respond(importDataset(request));
}
async function importDataset(request) {
  const form = await readUploadForm(request);
  if (form.getAll('file').length !== 1 || [...form.keys()].length !== 1)
    throw new UploadError(400, 'Choose one dataset file.');
  const file = form.get('file');
  const { format } = await validateDataset(file);
  const id = randomUUID();
  const metadata = {
    datasetId: id,
    filename: file.name,
    format,
    sizeBytes: file.size,
    inputKey: 'datasets/' + id + '/data.' + format,
  };
  await put(
    metadata.inputKey,
    Buffer.from(await file.arrayBuffer()),
    file.type || 'application/octet-stream'
  );
  await putJson(datasetKey(id), metadata);
  const job = await submitJob(metadata, { kind: 'profile' }, 'Profile dataset');
  return json({ jobId: job.id, status: job.status }, 202);
}
export function postGroupSum(request) {
  const denied = authorize(request);
  if (denied) return denied;
  return respond(
    runOperation(request, (options) => ({ kind: 'group', ...select_group_columns(options) }))
  );
}
export function postTableOperation(request) {
  const denied = authorize(request);
  if (denied) return denied;
  return respond(runOperation(request, validate_operation_options));
}
async function runOperation(request, check) {
  const { datasetId, operation } = await readDatasetOperation(request).catch((error) => {
    if (error instanceof SyntaxError) throw new UploadError(400, 'Invalid operation JSON.');
    throw error;
  });
  if (!datasetId) throw new UploadError(400, 'Import a dataset first.');
  const options = check(operation);
  const metadata = await readDataset(checkId(datasetId));
  if (!metadata.profile) throw new UploadError(409, 'Wait for the dataset profile to finish.');
  const job = await submitJob(metadata, options, operation_names[options.kind] || 'Group and sum');
  return json({ jobId: job.id, status: job.status }, 202);
}
export function getJobDetails(request, { params }) {
  const denied = authorize(request);
  if (denied) return denied;
  return respond(
    (async () => {
      const { jobId } = await params;
      const job = await getJob(checkId(jobId));
      const query = new URL(request.url).searchParams;
      const part = query.get('part');
      if (!part) return json(job);
      if (job.status !== 'completed') throw new UploadError(409, 'The job is not complete.');
      if (part === 'result') {
        return new Response(JSON.stringify(job.result, null, 2), {
          headers: {
            ...headers,
            'Content-Type': 'application/json',
            'Content-Disposition': 'attachment; filename="result-' + job.id + '.json"',
          },
        });
      }
      const files = await outputFiles(job);
      if (part === 'files')
        return json({ files: files.map((key, index) => ({ name: key.split('/').at(-1), index })) });
      if (part === 'data') {
        const index = Number(query.get('index'));
        if (!Number.isInteger(index) || !files[index])
          throw new UploadError(404, 'Output part not found.');
        const object = await get(files[index]);
        return new Response(object.Body.transformToWebStream(), {
          headers: {
            ...headers,
            'Content-Type': 'application/octet-stream',
            'Content-Disposition': 'attachment; filename="' + files[index].split('/').at(-1) + '"',
          },
        });
      }
      throw new UploadError(400, 'Unknown output request.');
    })()
  );
}
