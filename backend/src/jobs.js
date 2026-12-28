import { randomUUID } from "node:crypto";
import {
  EMRClient,
  AddJobFlowStepsCommand,
  DescribeStepCommand,
  ListInstancesCommand,
} from "@aws-sdk/client-emr";
import { UploadError } from "./validation.js";
import {
  checkId,
  getJson,
  putJson,
  list,
  s3Uri,
  readSummary,
  jobKey,
  datasetKey,
} from "./storage.js";

let emrClient;
const emr = () =>
  (emrClient ??= new EMRClient({
    region: process.env.AWS_REGION || "eu-north-1",
  }));
const script = () =>
  s3Uri(process.env.DATA_EMR_SCRIPT_KEY || "scripts/emr_job.py");
export const active = (status) => status === "queued" || status === "running";
export function clusterId() {
  const id = process.env.DATA_EMR_CLUSTER_ID?.trim();
  if (!id || !/^j-[A-Z0-9]+$/i.test(id))
    throw new UploadError(
      503,
      "Set DATA_EMR_CLUSTER_ID to a running EMR cluster ID.",
    );
  return id;
}
export async function submitJob(
  dataset,
  options,
  name,
  partitions = 0,
  executors = 0,
) {
  const id = randomUUID();
  const cluster = clusterId();
  const outputKey = "results/jobs/" + id;
  let job = {
    id,
    clusterId: cluster,
    stepId: null,
    datasetId: dataset.datasetId,
    filename: dataset.filename,
    operation: name,
    options,
    partitions,
    executors,
    inputFormat: dataset.format,
    inputKey: dataset.inputKey,
    sizeBytes: dataset.sizeBytes,
    originalDatasetId: dataset.originalDatasetId || dataset.datasetId,
    outputKey,
    status: "queued",
    submittedAt: new Date().toISOString(),
    startedAt: null,
    completedAt: null,
    error: null,
    preparedDatasetId: options.kind === "clean" ? randomUUID() : null,
  };
  await putJson(jobKey(id), job);
  try {
    const args = [
      "spark-submit",
      "--master",
      "yarn",
      "--deploy-mode",
      "cluster",
      "--conf",
      "spark.sql.files.maxPartitionBytes=8388608",
      ...(executors
        ? [
            "--conf",
            "spark.dynamicAllocation.enabled=false",
            "--num-executors",
            String(executors),
            "--executor-cores",
            "3",
            "--executor-memory",
            "6g",
          ]
        : []),
      script(),
      "--input",
      s3Uri(dataset.inputKey),
      "--format",
      dataset.format,
      "--output",
      s3Uri(outputKey),
      "--operation",
      JSON.stringify(options),
      "--partitions",
      String(partitions),
    ];
    const reply = await emr().send(
      new AddJobFlowStepsCommand({
        JobFlowId: cluster,
        Steps: [
          {
            Name: name + " [" + id.slice(0, 8) + "]",
            ActionOnFailure: "CONTINUE",
            HadoopJarStep: { Jar: "command-runner.jar", Args: args },
          },
        ],
      }),
    );
    job = { ...job, stepId: reply.StepIds?.[0] };
    if (!job.stepId) throw new Error("EMR did not return a step ID.");
    await putJson(jobKey(id), job);
    return job;
  } catch (error) {
    job = {
      ...job,
      status: "failed",
      completedAt: new Date().toISOString(),
      error:
        "EMR could not submit the job: " +
        (error.message || error.name).slice(0, 350),
    };
    await putJson(jobKey(id), job);
    throw new UploadError(502, job.error);
  }
}
export function mapState(state) {
  if (state === "PENDING") return "queued";
  if (state === "RUNNING" || state === "CANCEL_PENDING") return "running";
  if (state === "COMPLETED") return "completed";
  if (["FAILED", "CANCELLED", "INTERRUPTED"].includes(state)) return "failed";
  return null;
}
export async function refreshJob(job) {
  if (!active(job.status) || !job.stepId) return job;
  const reply = await emr().send(
    new DescribeStepCommand({ ClusterId: job.clusterId, StepId: job.stepId }),
  );
  const status = reply.Step?.Status;
  if (!status) return job;
  const next = mapState(status.State);
  if (!next) return job;
  const update = {
    ...job,
    status: next,
    startedAt: status.Timeline?.StartDateTime?.toISOString() || job.startedAt,
    completedAt: status.Timeline?.EndDateTime?.toISOString() || job.completedAt,
  };
  if (next === "completed") {
    // Saving the metadata again is safe when refreshing a job.
    try {
      const result = await readSummary(job.id);
      if (job.options.kind === "profile") {
        await putJson(datasetKey(job.datasetId), {
          datasetId: job.datasetId,
          filename: job.filename,
          format: job.inputFormat,
          inputKey: job.inputKey,
          sizeBytes: job.sizeBytes,
          profile: { ...result.profile, sizeBytes: job.sizeBytes },
        });
      } else if (job.preparedDatasetId) {
        await putJson(datasetKey(job.preparedDatasetId), {
          datasetId: job.preparedDatasetId,
          filename: job.filename.replace(/\.[^.]+$/, "") + "-prepared.parquet",
          inputKey: job.outputKey + "/data",
          format: "parquet",
          originalDatasetId: job.originalDatasetId,
          profile: result.profile,
        });
      }
      update.hasData = Boolean(result.hasData);
      update.hasData = Boolean(result.hasData);
      update.elapsedMs = result.elapsedMs ?? null;
    } catch (error) {
      update.status = "failed";
      update.error =
        "Spark finished, but publishing its result failed: " +
        (error.message || error.name).slice(0, 300);
    }
  }
  if (next === "failed") {
    const report = await readSummary(job.id, "error").catch(() => null);
    update.error = (
      report?.error ||
      status.FailureDetails?.Message ||
      status.StateChangeReason?.Message ||
      "EMR step " + status.State
    ).slice(0, 1500);
  }
  if (JSON.stringify(update) !== JSON.stringify(job))
    await putJson(jobKey(job.id), update);
  return update;
}
export async function getJob(id, includeResult = true) {
  const job = await refreshJob(await getJson(jobKey(checkId(id))));
  if (!includeResult || job.status !== "completed") return job;
  const result = await readSummary(job.id);
  if (job.options.kind === "profile") {
    result.datasetId = job.datasetId;
    result.profile.sizeBytes = job.sizeBytes;
  } else if (job.preparedDatasetId) {
    result.datasetId = job.preparedDatasetId;
    result.filename =
      job.filename.replace(/\.[^.]+$/, "") + "-prepared.parquet";
  }
  return { ...job, result };
}
export async function listJobs() {
  const keys = (await list("results/history/")).filter((key) =>
    key.endsWith(".json"),
  );
  const jobs = await Promise.all(
    keys.map(async (key) => refreshJob(await getJson(key))),
  );
  return jobs.sort((a, b) => b.submittedAt.localeCompare(a.submittedAt));
}
export async function outputFiles(job) {
  if (!job.hasData || job.status !== "completed") return [];
  return (await list(job.outputKey + "/data/")).filter(
    (key) =>
      key.split("/").at(-1).startsWith("part-") && key.endsWith(".parquet"),
  );
}
export async function workerCount(id = clusterId()) {
  let Marker;
  let count = 0;
  do {
    const reply = await emr().send(
      new ListInstancesCommand({
        ClusterId: id,
        InstanceGroupTypes: ["CORE", "TASK"],
        InstanceStates: ["RUNNING"],
        Marker,
      }),
    );
    count += (reply.Instances || []).length;
    Marker = reply.Marker;
  } while (Marker);
  return count;
}
export async function waitForJob(id, interval = 3000) {
  for (;;) {
    const job = await getJob(id);
    if (!active(job.status)) return job;
    await new Promise((resolve) => setTimeout(resolve, interval));
  }
}
