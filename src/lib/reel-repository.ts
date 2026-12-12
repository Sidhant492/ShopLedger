import { createHash, randomUUID } from 'node:crypto';
import { readFile, rm, stat, unlink } from 'node:fs/promises';
import { ObjectId } from 'mongodb';
import { getMongoDb } from './mongodb';
import type { ReelPlan, TimedScene } from './types';
import { getGenerationArtifactDirectory, getPrivateMediaPath } from './media-storage';
import { deleteGenerationArtifacts, hasR2StorageConfigured, removePrivateMediaObject, uploadPrivateMedia } from './r2-storage';

export const GENERATION_STEPS = [
  'planning',
  'preflight',
  'synthesizing',
  'aligning',
  'rendering',
  'recording_media',
] as const;

export type GenerationStep = typeof GENERATION_STEPS[number];

type StartGenerationInput = {
  workspaceId: string;
  userId: string;
  idempotencyKey: string;
  topic: string;
  generationPrompt?: string;
  audience: string;
  tone: string;
  voiceSelection: string;
  providerVoiceId: string;
  modelId: string;
  planPreviewId: string;
};

function toObjectId(value: string) {
  if (!ObjectId.isValid(value)) throw new Error('Invalid workspace or record identifier.');
  return new ObjectId(value);
}

function isDuplicateKey(error: unknown) {
  return (error as { code?: number })?.code === 11000;
}

let indexesPromise: Promise<void> | undefined;

export async function ensureReelIndexes() {
  if (!indexesPromise) {
    indexesPromise = (async () => {
      const db = await getMongoDb();
      await Promise.all([
        db.collection('reels').createIndex({ workspaceId: 1, createdAt: -1 }),
        db.collection('reels').createIndex({ workspaceId: 1, createdAt: -1, _id: -1 }),
        db.collection('reels').createIndex({ workspaceId: 1, updatedAt: -1, _id: -1 }),
        db.collection('reels').createIndex({ workspaceId: 1, status: 1, updatedAt: -1, _id: -1 }),
        db.collection('reels').createIndex(
          { workspaceId: 1, legacyId: 1 },
          { unique: true, partialFilterExpression: { legacyId: { $type: 'string' } } },
        ),
        db.collection('reel_revisions').createIndex({ workspaceId: 1, reelId: 1, version: 1 }, { unique: true }),
        db.collection('generation_jobs').createIndex({ workspaceId: 1, idempotencyKey: 1 }, { unique: true }),
        db.collection('generation_jobs').createIndex({ workspaceId: 1, reelId: 1, createdAt: -1 }),
        db.collection('generation_jobs').createIndex({ workspaceId: 1, createdAt: -1 }),
        db.collection('usage_events').createIndex({ workspaceId: 1, sourceJobId: 1 }, { unique: true }),
        db.collection('usage_events').createIndex({ workspaceId: 1, createdAt: -1 }),
        db.collection('generation_plan_previews').createIndex({ workspaceId: 1, createdAt: -1 }),
        db.collection('generation_plan_previews').createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 }),
        db.collection('reel_revisions').createIndex(
          { workspaceId: 1, generationJobId: 1 },
          { unique: true, partialFilterExpression: { generationJobId: { $type: 'objectId' } } },
        ),
        db.collection('media_assets').createIndex({ workspaceId: 1, mediaId: 1, kind: 1 }, { unique: true }),
        db.collection('media_assets').createIndex({ workspaceId: 1, reelId: 1, kind: 1 }),
        db.collection('voice_profiles').createIndex({ workspaceId: 1, profileKey: 1 }, { unique: true }),
        db.collection('voice_profiles').createIndex({ workspaceId: 1, enabled: 1, approvalStatus: 1, gender: 1, displayName: 1 }),
      ]);
    })().catch((error) => {
      indexesPromise = undefined;
      throw error;
    });
  }
  await indexesPromise;
}

export async function createWorkspacePlanPreview(input: {
  workspaceId: string;
  userId: string;
  topic: string;
  generationPrompt: string;
  audience: string;
  tone: string;
  plan: ReelPlan;
}) {
  await ensureReelIndexes();
  const { usage: _usage, ...planSnapshot } = input.plan;
  const now = new Date();
  const previewId = new ObjectId();
  const expiresAt = new Date(now.getTime() + 7 * 24 * 60 * 60 * 1000);
  await (await getMongoDb()).collection('generation_plan_previews').insertOne({
    _id: previewId,
    workspaceId: toObjectId(input.workspaceId),
    createdBy: input.userId,
    status: 'ready',
    topic: input.topic,
    generationPrompt: input.generationPrompt,
    audience: input.audience,
    tone: input.tone,
    plan: planSnapshot,
    createdAt: now,
    expiresAt,
  });
  return { previewId: previewId.toHexString(), expiresAt };
}

export async function createGenerationRecords(input: StartGenerationInput) {
  await ensureReelIndexes();
  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const idempotencyKey = input.idempotencyKey.trim();
  if (!idempotencyKey || idempotencyKey.length > 128) throw new Error('A valid generation request key is required.');

  const jobs = db.collection('generation_jobs');
  const existing = await jobs.findOne({ workspaceId, idempotencyKey });
  if (existing) {
    return {
      created: false as const,
      reelId: String(existing.reelId),
      jobId: String(existing._id),
      status: String(existing.status),
    };
  }

  if (!ObjectId.isValid(input.planPreviewId)) throw new Error('SCRIPT_PREVIEW_REQUIRED');
  const planPreview = await db.collection('generation_plan_previews').findOne({
    _id: toObjectId(input.planPreviewId),
    workspaceId,
    createdBy: input.userId,
    status: 'ready',
    expiresAt: { $gt: new Date() },
  });
  if (!planPreview
    || planPreview.topic !== input.topic
    || planPreview.generationPrompt !== (input.generationPrompt?.trim() || input.topic)
    || planPreview.audience !== input.audience
    || planPreview.tone !== input.tone) {
    throw new Error('SCRIPT_PREVIEW_EXPIRED');
  }
  const approvedPlan = planPreview.plan as ReelPlan | undefined;
  if (!approvedPlan || typeof approvedPlan.title !== 'string' || typeof approvedPlan.script !== 'string'
    || !Array.isArray(approvedPlan.scenes) || approvedPlan.scenes.length < 3
    || approvedPlan.preflight?.status !== 'passed') {
    throw new Error('SCRIPT_PREVIEW_INVALID');
  }

  const now = new Date();
  const reelId = new ObjectId();
  const jobId = new ObjectId();
  const reel = {
    _id: reelId,
    workspaceId,
    createdBy: input.userId,
    title: input.topic.slice(0, 120),
    topic: input.topic,
    audience: input.audience,
    tone: input.tone,
    language: 'en-IN',
    targetDurationSeconds: { min: 60, max: 90 },
    aspectRatio: '9:16',
    status: 'generating',
    currentRevisionId: null,
    currentJobId: jobId,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
  };
  const job = {
    _id: jobId,
    workspaceId,
    reelId,
    mediaId: randomUUID(),
    revisionId: null,
    requestedBy: input.userId,
    idempotencyKey,
    status: 'queued',
    currentStep: null,
    steps: GENERATION_STEPS.map((name) => ({
      name,
      status: 'pending',
      attempts: 0,
      startedAt: null,
      completedAt: null,
      artifactIds: [],
    })),
    promptSnapshot: { topic: input.topic, generationPrompt: input.generationPrompt?.trim() || input.topic, audience: input.audience, tone: input.tone, planPreviewId: input.planPreviewId },
    planSnapshot: approvedPlan,
    preflight: approvedPlan.preflight,
    voiceProfileSnapshot: {
      profileKey: input.voiceSelection,
      provider: 'elevenlabs',
      providerVoiceId: input.providerVoiceId,
      modelId: input.modelId,
    },
    providerRequestIds: { gemini: null, elevenlabs: null },
    usage: {
      geminiInputTokens: 0,
      geminiOutputTokens: 0,
      geminiTokens: 0,
      geminiPlanAttempts: 0,
      elevenlabsCharacters: null,
      estimatedCost: null,
      currency: null,
      costEstimateComplete: false,
    },
    error: null,
    createdAt: now,
    startedAt: null,
    completedAt: null,
    updatedAt: now,
  };

  await db.collection('reels').insertOne(reel);
  try {
    await jobs.insertOne(job);
  } catch (error) {
    await db.collection('reels').deleteOne({ _id: reelId, workspaceId });
    if (!isDuplicateKey(error)) throw error;
    const concurrent = await jobs.findOne({ workspaceId, idempotencyKey });
    if (concurrent) {
      return {
        created: false as const,
        reelId: String(concurrent.reelId),
        jobId: String(concurrent._id),
        status: String(concurrent.status),
      };
    }
    throw error;
  }

  return { created: true as const, reelId: reelId.toHexString(), jobId: jobId.toHexString(), status: 'queued' };
}

export async function createRevisionGenerationRecords(input: {
  workspaceId: string;
  userId: string;
  reelId: string;
  idempotencyKey: string;
  topic: string;
}) {
  await ensureReelIndexes();
  if (!ObjectId.isValid(input.reelId)) return { kind: 'not_found' as const };
  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const reelId = toObjectId(input.reelId);
  const idempotencyKey = input.idempotencyKey.trim();
  if (!idempotencyKey || idempotencyKey.length > 128) return { kind: 'invalid_key' as const };

  const jobs = db.collection('generation_jobs');
  const existing = await jobs.findOne({ workspaceId, idempotencyKey });
  if (existing) {
    if (String(existing.reelId) !== input.reelId) return { kind: 'key_conflict' as const };
    return {
      kind: 'existing' as const,
      reelId: String(existing.reelId),
      jobId: String(existing._id),
      status: String(existing.status),
    };
  }

  const reels = db.collection('reels');
  const reel = await reels.findOne({ _id: reelId, workspaceId });
  if (!reel || !reel.currentRevisionId) return { kind: 'not_found' as const };
  if (!['draft', 'failed'].includes(String(reel.status))) return { kind: 'not_revisionable' as const };

  const revisions = db.collection('reel_revisions');
  const currentRevision = await revisions.findOne({ _id: reel.currentRevisionId, reelId, workspaceId });
  if (!currentRevision) return { kind: 'not_revisionable' as const };
  let feedbackRevision = currentRevision;
  if (currentRevision.review?.status !== 'changes_requested') {
    if (reel.status !== 'failed') return { kind: 'not_revisionable' as const };
    feedbackRevision = await revisions.find({ workspaceId, reelId, 'review.status': 'changes_requested' })
      .sort({ version: -1 })
      .limit(1)
      .next() as typeof currentRevision;
    if (!feedbackRevision) return { kind: 'not_revisionable' as const };
  }

  const revisionInstructions = typeof feedbackRevision.review?.comment === 'string'
    ? feedbackRevision.review.comment.trim()
    : '';
  if (!revisionInstructions) return { kind: 'not_revisionable' as const };

  const voiceSnapshot = currentRevision.voiceProfileSnapshot || {};
  const providerVoiceId = typeof voiceSnapshot.providerVoiceId === 'string' ? voiceSnapshot.providerVoiceId : '';
  if (!providerVoiceId) return { kind: 'voice_unavailable' as const };

  const now = new Date();
  const jobId = new ObjectId();
  const audience = String(reel.audience || DEFAULT_AUDIENCE);
  const tone = String(reel.tone || DEFAULT_TONE);
  const job = {
    _id: jobId,
    workspaceId,
    reelId,
    mediaId: randomUUID(),
    revisionId: null,
    requestedBy: input.userId,
    idempotencyKey,
    status: 'queued',
    currentStep: null,
    steps: GENERATION_STEPS.map((name) => ({
      name,
      status: 'pending',
      attempts: 0,
      startedAt: null,
      completedAt: null,
      artifactIds: [],
    })),
    promptSnapshot: { topic: input.topic, audience, tone, revisionInstructions },
    voiceProfileSnapshot: voiceSnapshot,
    providerRequestIds: { gemini: null, elevenlabs: null },
    usage: {
      geminiInputTokens: null,
      geminiOutputTokens: null,
      geminiTokens: null,
      geminiPlanAttempts: null,
      elevenlabsCharacters: null,
      estimatedCost: null,
      currency: null,
      costEstimateComplete: false,
    },
    preflight: null,
    error: null,
    createdAt: now,
    startedAt: null,
    completedAt: null,
    updatedAt: now,
  };

  try {
    await jobs.insertOne(job);
  } catch (error) {
    if (isDuplicateKey(error)) {
      const concurrent = await jobs.findOne({ workspaceId, idempotencyKey });
      if (concurrent && String(concurrent.reelId) === input.reelId) {
        return {
          kind: 'existing' as const,
          reelId: String(concurrent.reelId),
          jobId: String(concurrent._id),
          status: String(concurrent.status),
        };
      }
      if (concurrent) return { kind: 'key_conflict' as const };
    }
    throw error;
  }

  try {
    const updated = await reels.updateOne(
      { _id: reelId, workspaceId, status: reel.status, currentRevisionId: reel.currentRevisionId },
      {
        $set: {
          topic: input.topic,
          audience,
          tone,
          status: 'generating',
          currentJobId: jobId,
          updatedAt: now,
        },
      },
    );
    if (!updated.matchedCount) {
      await jobs.deleteOne({ _id: jobId, workspaceId });
      return { kind: 'not_revisionable' as const };
    }
  } catch (error) {
    await jobs.deleteOne({ _id: jobId, workspaceId }).catch(() => undefined);
    throw error;
  }

  return {
    kind: 'created' as const,
    reelId: input.reelId,
    jobId: jobId.toHexString(),
    status: 'queued',
    topic: input.topic,
    audience,
    tone,
    voiceSelection: String(voiceSnapshot.profileKey || ''),
    providerVoiceId,
    modelId: String(voiceSnapshot.modelId || process.env.ELEVENLABS_MODEL_ID || 'eleven_multilingual_v2'),
    revisionInstructions,
  };
}

export async function createSceneRenderGenerationRecords(input: {
  workspaceId: string;
  userId: string;
  reelId: string;
  revisionId: string;
  sceneId: string;
  idempotencyKey: string;
  changes: {
    heading: string;
    onScreenText: string;
    visualType: 'process' | 'cycle' | 'compare' | 'concept';
    visualLabels: string[];
  };
}) {
  await ensureReelIndexes();
  if (!ObjectId.isValid(input.reelId) || !ObjectId.isValid(input.revisionId)) return { kind: 'not_found' as const };
  const idempotencyKey = input.idempotencyKey.trim();
  if (!idempotencyKey || idempotencyKey.length > 128) return { kind: 'invalid_key' as const };

  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const reelId = toObjectId(input.reelId);
  const revisionId = toObjectId(input.revisionId);
  const jobs = db.collection('generation_jobs');
  const existing = await jobs.findOne({ workspaceId, idempotencyKey });
  if (existing) {
    if (String(existing.reelId) !== input.reelId) return { kind: 'key_conflict' as const };
    return { kind: 'existing' as const, reelId: String(existing.reelId), jobId: String(existing._id), status: String(existing.status) };
  }

  const reel = await db.collection('reels').findOne({ _id: reelId, workspaceId, currentRevisionId: revisionId });
  if (!reel) return { kind: 'not_found' as const };
  if (!['draft', 'failed', 'needs_review', 'ready'].includes(String(reel.status))) return { kind: 'not_revisionable' as const };

  const revisions = db.collection('reel_revisions');
  const sourceRevision = await revisions.findOne({ _id: revisionId, reelId, workspaceId });
  if (!sourceRevision || !Array.isArray(sourceRevision.scenes)) return { kind: 'not_revisionable' as const };
  const sourceScene = sourceRevision.scenes.find((scene: Record<string, unknown>, index: number) =>
    String(scene.sceneId || `scene-${index + 1}`) === input.sceneId,
  );
  if (!sourceScene) return { kind: 'scene_not_found' as const };

  const audioAsset = sourceRevision.reusedAudioAssetId
    ? await db.collection('media_assets').findOne({ _id: sourceRevision.reusedAudioAssetId, workspaceId, reelId, kind: 'audio', deletedAt: null })
    : await db.collection('media_assets').findOne({ workspaceId, reelId, revisionId, kind: 'audio', deletedAt: null });
  if (!audioAsset) return { kind: 'audio_not_found' as const };

  const now = new Date();
  const jobId = new ObjectId();
  const newRevisionId = new ObjectId();
  const version = (await revisions.countDocuments({ workspaceId, reelId })) + 1;
  const scenes = sourceRevision.scenes.map((scene: Record<string, any>, index: number) => {
    if (String(scene.sceneId || `scene-${index + 1}`) !== input.sceneId) return scene;
    return {
      ...scene,
      heading: input.changes.heading,
      onScreenText: input.changes.onScreenText,
      visualType: input.changes.visualType,
      visualLabels: input.changes.visualLabels,
    };
  });
  const revision = {
    ...sourceRevision,
    _id: newRevisionId,
    version,
    generationJobId: jobId,
    previousRevisionId: revisionId,
    reusedAudioAssetId: audioAsset._id,
    scenes,
    review: { status: 'pending', reviewedBy: null, reviewedAt: null, comment: null },
    createdBy: input.userId,
    createdAt: now,
  };
  const reusedSteps = new Set<GenerationStep>(['planning', 'preflight', 'synthesizing', 'aligning']);
  const job = {
    _id: jobId,
    workspaceId,
    reelId,
    mediaId: randomUUID(),
    revisionId: newRevisionId,
    sourceRevisionId: revisionId,
    mode: 'render_only',
    reusedAudioAssetId: audioAsset._id,
    requestedBy: input.userId,
    idempotencyKey,
    status: 'queued',
    currentStep: null,
    steps: GENERATION_STEPS.map((name) => ({
      name,
      status: reusedSteps.has(name) ? 'succeeded' : 'pending',
      reused: reusedSteps.has(name),
      attempts: 0,
      startedAt: null,
      completedAt: reusedSteps.has(name) ? now : null,
      artifactIds: [],
    })),
    promptSnapshot: sourceRevision.promptSnapshot || { topic: reel.topic, audience: reel.audience, tone: reel.tone },
    voiceProfileSnapshot: sourceRevision.voiceProfileSnapshot || {},
    providerRequestIds: { gemini: null, elevenlabs: null },
    usage: { geminiInputTokens: null, geminiOutputTokens: null, geminiTokens: null, geminiPlanAttempts: null, elevenlabsCharacters: null, estimatedCost: null, currency: null, costEstimateComplete: false },
    preflight: sourceRevision.preflight || null,
    error: null,
    createdAt: now,
    startedAt: null,
    completedAt: null,
    updatedAt: now,
  };

  try {
    await jobs.insertOne(job);
    await revisions.insertOne(revision);
  } catch (error) {
    await jobs.deleteOne({ _id: jobId, workspaceId }).catch(() => undefined);
    await revisions.deleteOne({ _id: newRevisionId, workspaceId }).catch(() => undefined);
    if (isDuplicateKey(error)) {
      const concurrent = await jobs.findOne({ workspaceId, idempotencyKey });
      if (concurrent && String(concurrent.reelId) === input.reelId) {
        return { kind: 'existing' as const, reelId: String(concurrent.reelId), jobId: String(concurrent._id), status: String(concurrent.status) };
      }
    }
    throw error;
  }

  const updated = await db.collection('reels').updateOne(
    { _id: reelId, workspaceId, currentRevisionId: revisionId, status: reel.status },
    { $set: { currentRevisionId: newRevisionId, currentJobId: jobId, status: 'generating', updatedAt: now } },
  );
  if (!updated.matchedCount) {
    await Promise.all([
      jobs.deleteOne({ _id: jobId, workspaceId }),
      revisions.deleteOne({ _id: newRevisionId, workspaceId }),
    ]);
    return { kind: 'not_revisionable' as const };
  }
  return { kind: 'created' as const, reelId: input.reelId, jobId: jobId.toHexString(), status: 'queued', revisionId: newRevisionId.toHexString() };
}

export async function startGenerationStep(workspaceIdValue: string, jobIdValue: string, step: GenerationStep) {
  const db = await getMongoDb();
  const now = new Date();
  const jobs = db.collection('generation_jobs');
  const filter = { _id: toObjectId(jobIdValue), workspaceId: toObjectId(workspaceIdValue), status: { $in: ['queued', 'running'] } };
  await jobs.updateOne({ ...filter, startedAt: null }, { $set: { startedAt: now } });
  const result = await jobs.updateOne(
    filter,
    {
      $set: {
        status: 'running',
        currentStep: step,
        updatedAt: now,
        'steps.$[step].status': 'running',
        'steps.$[step].startedAt': now,
      },
      $inc: { 'steps.$[step].attempts': 1 },
    },
    { arrayFilters: [{ 'step.name': step }] },
  );
  if (!result.matchedCount) throw new Error('Generation job is no longer active.');
}

export async function finishGenerationStep(workspaceIdValue: string, jobIdValue: string, step: GenerationStep) {
  const db = await getMongoDb();
  const now = new Date();
  const result = await db.collection('generation_jobs').updateOne(
    { _id: toObjectId(jobIdValue), workspaceId: toObjectId(workspaceIdValue), status: 'running' },
    {
      $set: {
        updatedAt: now,
        'steps.$[step].status': 'succeeded',
        'steps.$[step].completedAt': now,
      },
    },
    { arrayFilters: [{ 'step.name': step }] },
  );
  if (!result.matchedCount) throw new Error('Generation job is no longer active.');
}

export async function createRevisionFromPlan(input: {
  workspaceId: string;
  reelId: string;
  jobId: string;
  createdBy: string;
  plan: ReelPlan;
  topic: string;
  generationPrompt?: string;
  audience: string;
  tone: string;
  voiceSelection: string;
  providerVoiceId: string;
  modelId: string;
  revisionInstructions?: string;
}) {
  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const reelId = toObjectId(input.reelId);
  const jobId = toObjectId(input.jobId);
  const revisions = db.collection('reel_revisions');
  const existingRevision = await revisions.findOne({ workspaceId, reelId, generationJobId: jobId });
  if (existingRevision) {
    const now = new Date();
    await Promise.all([
      db.collection('reels').updateOne(
        { _id: reelId, workspaceId },
        { $set: { title: input.plan.title, currentRevisionId: existingRevision._id, updatedAt: now } },
      ),
      db.collection('generation_jobs').updateOne(
        { _id: jobId, workspaceId },
        { $set: { revisionId: existingRevision._id, preflight: input.plan.preflight, updatedAt: now } },
      ),
    ]);
    return String(existingRevision._id);
  }
  const version = (await revisions.countDocuments({ workspaceId, reelId })) + 1;
  const revisionId = new ObjectId();
  const now = new Date();

  await revisions.insertOne({
    _id: revisionId,
    workspaceId,
    reelId,
    version,
    generationJobId: jobId,
    promptSnapshot: {
      topic: input.topic,
      audience: input.audience,
      tone: input.tone,
      ...(input.generationPrompt ? { generationPrompt: input.generationPrompt } : {}),
      ...(input.revisionInstructions ? { revisionInstructions: input.revisionInstructions } : {}),
    },
    promptVersion: 'reel-plan-v1',
    voiceProfileSnapshot: {
      profileKey: input.voiceSelection,
      provider: 'elevenlabs',
      providerVoiceId: input.providerVoiceId,
      modelId: input.modelId,
    },
    title: input.plan.title,
    script: input.plan.script,
    scenes: input.plan.scenes.map((scene, index) => ({
      ...scene,
      sceneId: `scene-${index + 1}`,
      startSeconds: null,
      endSeconds: null,
    })),
    sourceReferences: [],
    preflight: input.plan.preflight,
    actualDurationSeconds: null,
    review: { status: 'pending', reviewedBy: null, reviewedAt: null, comment: null },
    createdBy: input.createdBy,
    createdAt: now,
  });

  await Promise.all([
    db.collection('reels').updateOne(
      { _id: reelId, workspaceId },
      { $set: { title: input.plan.title, currentRevisionId: revisionId, updatedAt: now } },
    ),
    db.collection('generation_jobs').updateOne(
      { _id: jobId, workspaceId },
      {
        $set: {
          revisionId,
          preflight: input.plan.preflight,
          ...(input.plan.usage ? {
            'usage.geminiInputTokens': input.plan.usage.geminiInputTokens,
            'usage.geminiOutputTokens': input.plan.usage.geminiOutputTokens,
            'usage.geminiTokens': input.plan.usage.geminiTokens,
            'usage.geminiPlanAttempts': input.plan.preflight.attempts,
          } : {}),
          updatedAt: now,
        },
      },
    ),
  ]);

  return revisionId.toHexString();
}

export async function updateRevisionAlignment(input: {
  workspaceId: string;
  reelId: string;
  revisionId: string;
  scenes: TimedScene[];
  actualDurationSeconds: number;
}) {
  const db = await getMongoDb();
  const result = await db.collection('reel_revisions').updateOne(
    {
      _id: toObjectId(input.revisionId),
      reelId: toObjectId(input.reelId),
      workspaceId: toObjectId(input.workspaceId),
    },
    {
      $set: {
        scenes: input.scenes,
        actualDurationSeconds: input.actualDurationSeconds,
      },
    },
  );
  if (!result.matchedCount) throw new Error('The Reel revision could not be saved.');
}

export async function updateGenerationUsage(input: {
  workspaceId: string;
  jobId: string;
  geminiInputTokens?: number | null;
  geminiOutputTokens?: number | null;
  geminiTokens?: number | null;
  elevenlabsCharacters?: number;
  elevenlabsRequestId?: string | null;
}) {
  const jobs = (await getMongoDb()).collection('generation_jobs');
  const filter = { _id: toObjectId(input.jobId), workspaceId: toObjectId(input.workspaceId) };
  const job = await jobs.findOne(filter);
  if (!job) return;

  const usage = { ...(job.usage || {}) } as Record<string, unknown>;
  for (const field of ['geminiInputTokens', 'geminiOutputTokens', 'geminiTokens', 'elevenlabsCharacters'] as const) {
    if (input[field] !== undefined) usage[field] = input[field];
  }
  const readRate = (name: string) => {
    const value = process.env[name]?.trim() || '';
    if (!value) return null;
    const rate = Number(value);
    return Number.isFinite(rate) && rate >= 0 ? rate : null;
  };
  const inputRate = readRate('GEMINI_INPUT_USD_PER_MILLION_TOKENS');
  const outputRate = readRate('GEMINI_OUTPUT_USD_PER_MILLION_TOKENS');
  const speechRate = readRate('ELEVENLABS_USD_PER_1000_CHARACTERS');
  const inputTokens = usage.geminiInputTokens;
  const outputTokens = usage.geminiOutputTokens;
  const characters = usage.elevenlabsCharacters;
  const complete = inputRate !== null && outputRate !== null && speechRate !== null
    && typeof inputTokens === 'number' && Number.isFinite(inputTokens)
    && typeof outputTokens === 'number' && Number.isFinite(outputTokens)
    && typeof characters === 'number' && Number.isFinite(characters);
  const estimatedCost = complete
    ? Math.round((Number(inputTokens) * inputRate / 1_000_000 + Number(outputTokens) * outputRate / 1_000_000 + Number(characters) * speechRate / 1_000) * 1e8) / 1e8
    : null;

  const set: Record<string, unknown> = {
    updatedAt: new Date(),
    'usage.geminiInputTokens': usage.geminiInputTokens ?? null,
    'usage.geminiOutputTokens': usage.geminiOutputTokens ?? null,
    'usage.geminiTokens': usage.geminiTokens ?? null,
    'usage.elevenlabsCharacters': usage.elevenlabsCharacters ?? null,
    'usage.estimatedCost': estimatedCost,
    'usage.currency': complete ? 'USD' : null,
    'usage.costEstimateComplete': complete,
  };
  if (input.elevenlabsRequestId !== undefined) set['providerRequestIds.elevenlabs'] = input.elevenlabsRequestId;
  await jobs.updateOne(filter, { $set: set });
}

export async function beginGeminiUsageEvent(input: {
  workspaceId: string;
  requestId: string;
  sourceType: 'prompt_refinement' | 'script_preview';
  model: string;
}) {
  const eventId = new ObjectId();
  await (await getMongoDb()).collection('usage_events').insertOne({
    _id: eventId,
    workspaceId: toObjectId(input.workspaceId),
    sourceJobId: eventId,
    sourceType: input.sourceType,
    sourceRequestId: input.requestId,
    provider: 'gemini',
    model: input.model,
    createdAt: new Date(),
    status: 'pending',
    mode: input.sourceType,
    usage: {
      geminiInputTokens: null,
      geminiOutputTokens: null,
      geminiTokens: null,
      elevenlabsCharacters: 0,
      estimatedCost: null,
      currency: null,
      costEstimateComplete: false,
    },
  });
  return eventId.toHexString();
}

export async function finalizeGeminiUsageEvent(input: {
  workspaceId: string;
  eventId: string;
  status: 'succeeded' | 'failed';
  geminiInputTokens: number | null;
  geminiOutputTokens: number | null;
  geminiTokens: number | null;
  usageComplete?: boolean;
}) {
  if (!ObjectId.isValid(input.eventId)) throw new Error('Invalid Gemini usage event identifier.');
  const readRate = (name: string) => {
    const value = process.env[name]?.trim() || '';
    if (!value) return null;
    const rate = Number(value);
    return Number.isFinite(rate) && rate >= 0 ? rate : null;
  };
  const inputRate = readRate('GEMINI_INPUT_USD_PER_MILLION_TOKENS');
  const outputRate = readRate('GEMINI_OUTPUT_USD_PER_MILLION_TOKENS');
  const inputTokens = input.geminiInputTokens;
  const outputTokens = input.geminiOutputTokens;
  const complete = input.usageComplete !== false && inputRate !== null && outputRate !== null
    && typeof inputTokens === 'number' && Number.isFinite(inputTokens)
    && typeof outputTokens === 'number' && Number.isFinite(outputTokens);
  const estimatedCost = complete
    ? Math.round((Number(inputTokens) * inputRate / 1_000_000 + Number(outputTokens) * outputRate / 1_000_000) * 1e8) / 1e8
    : null;
  const db = await getMongoDb();
  const result = await db.collection('usage_events').updateOne(
    { _id: toObjectId(input.eventId), workspaceId: toObjectId(input.workspaceId), provider: 'gemini' },
    { $set: {
      status: input.status,
      updatedAt: new Date(),
      'usage.geminiInputTokens': inputTokens,
      'usage.geminiOutputTokens': outputTokens,
      'usage.geminiTokens': input.geminiTokens,
      'usage.estimatedCost': estimatedCost,
      'usage.currency': complete ? 'USD' : null,
      'usage.costEstimateComplete': complete,
    } },
  );
  if (!result.matchedCount) throw new Error('The reserved Gemini usage event could not be finalized.');
}

export type LocalMediaInput = {
  mediaId: string;
  kind: 'audio' | 'video';
  filePath: string;
  durationSeconds: number;
  contentType: string;
  width?: number;
  height?: number;
  codec?: string;
};

export type LegacyReelInput = {
  id: string;
  title: string;
  script: string;
  topic: string;
  audience?: string;
  tone?: string;
  scenes: Array<{
    heading: string;
    narration: string;
    onScreenText: string;
    visualType?: string;
    visualLabels?: string[];
    startSeconds: number;
    endSeconds: number;
  }>;
  durationSeconds: number;
  createdAt: string;
};

export async function createMediaAssetRecords(input: {
  workspaceId: string;
  reelId: string;
  revisionId: string;
  jobId?: string | null;
  files: LocalMediaInput[];
}) {
  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const reelId = toObjectId(input.reelId);
  const revisionId = toObjectId(input.revisionId);
  const generationJobId = input.jobId ? toObjectId(input.jobId) : null;
  const now = new Date();
  const mediaAssets = db.collection('media_assets');
  const assets: Array<Record<string, any>> = [];

  const matchesOwner = (asset: Record<string, any>) => (
    String(asset.reelId) === reelId.toHexString()
    && String(asset.revisionId) === revisionId.toHexString()
    && String(asset.generationJobId || '') === String(generationJobId || '')
  );

  const removeUnreferencedUpload = async (storage: { provider: string; objectKey: string }) => {
    if (storage.provider !== 'r2') return;
    const reference = await mediaAssets.findOne({ 'storage.objectKey': storage.objectKey }, { projection: { _id: 1 } });
    if (!reference) await removePrivateMediaObject(storage.objectKey);
  };

  for (const file of input.files) {
    const filter = { workspaceId, mediaId: file.mediaId, kind: file.kind };
    const existing = await mediaAssets.findOne(filter);
    if (existing) {
      if (!matchesOwner(existing) || existing.deletedAt != null) {
        throw new Error('A media asset already exists for a different or inactive Reel revision.');
      }
      assets.push(existing);
      continue;
    }

    const info = await stat(file.filePath);
    const bytes = await readFile(file.filePath);
    const storage = await uploadPrivateMedia({
      filePath: file.filePath,
      mediaId: file.mediaId,
      kind: file.kind,
      contentType: file.contentType,
      byteSize: info.size,
    });
    const asset = {
      _id: new ObjectId(),
      workspaceId,
      reelId,
      revisionId,
      generationJobId,
      mediaId: file.mediaId,
      kind: file.kind,
      storage,
      contentType: file.contentType,
      byteSize: info.size,
      sha256: createHash('sha256').update(bytes).digest('hex'),
      durationSeconds: file.durationSeconds,
      width: file.width ?? null,
      height: file.height ?? null,
      codec: file.codec ?? null,
      createdAt: now,
      deletedAt: null,
    };

    try {
      await mediaAssets.insertOne(asset);
      assets.push(asset);
    } catch (error) {
      const concurrentAsset = await mediaAssets.findOne(filter);
      if (concurrentAsset && matchesOwner(concurrentAsset) && concurrentAsset.deletedAt == null) {
        if (storage.provider === 'r2' && concurrentAsset.storage?.objectKey !== storage.objectKey) {
          await removeUnreferencedUpload(storage).catch(() => undefined);
        }
        assets.push(concurrentAsset);
        continue;
      }
      await removeUnreferencedUpload(storage).catch(() => undefined);
      throw error;
    }
  }

  if (generationJobId) {
    await db.collection('generation_jobs').updateOne(
      { _id: generationJobId, workspaceId },
      {
        $set: { updatedAt: now },
        $addToSet: { 'steps.$[step].artifactIds': { $each: assets.map((asset) => asset._id) } },
      } as any,
      { arrayFilters: [{ 'step.name': 'recording_media' }] },
    );
  }
  return assets.map((asset) => ({
    id: asset._id.toHexString(),
    mediaId: asset.mediaId,
    kind: asset.kind,
    url: '/api/media/' + asset.mediaId + '?kind=' + asset.kind,
  }));
}
export async function deleteMediaAssetRecordsForJob(workspaceIdValue: string, jobIdValue: string) {
  const db = await getMongoDb();
  const filter = {
    workspaceId: toObjectId(workspaceIdValue),
    generationJobId: toObjectId(jobIdValue),
  };
  const assets = await db.collection('media_assets').find(filter).toArray();
  await Promise.all(assets
    .filter((asset) => asset.storage?.provider === 'r2' && typeof asset.storage.objectKey === 'string')
    .map((asset) => removePrivateMediaObject(asset.storage.objectKey).catch(() => undefined)));
  await db.collection('media_assets').deleteMany(filter);
}

export async function completeGeneration(workspaceIdValue: string, reelIdValue: string, jobIdValue: string) {
  const db = await getMongoDb();
  const workspaceId = toObjectId(workspaceIdValue);
  const reelId = toObjectId(reelIdValue);
  const jobId = toObjectId(jobIdValue);
  const now = new Date();
  const jobUpdate = await db.collection('generation_jobs').updateOne(
    { _id: jobId, workspaceId, status: { $in: ['queued', 'running'] } },
    { $set: { status: 'succeeded', currentStep: null, completedAt: now, updatedAt: now, error: null } },
  );

  if (!jobUpdate.matchedCount) {
    const existingJob = await db.collection('generation_jobs').findOne(
      { _id: jobId, workspaceId },
      { projection: { status: 1 } },
    );
    if (existingJob?.status !== 'succeeded') {
      throw new Error('Generation was cancelled or stopped before it could complete.');
    }
  }

  const reelUpdate = await db.collection('reels').updateOne(
    { _id: reelId, workspaceId, currentJobId: jobId, status: 'generating' },
    { $set: { status: 'needs_review', updatedAt: now } },
  );
  if (!reelUpdate.matchedCount) {
    const existingReel = await db.collection('reels').findOne(
      { _id: reelId, workspaceId, currentJobId: jobId },
      { projection: { status: 1 } },
    );
    if (existingReel?.status !== 'needs_review') {
      throw new Error('Reel is no longer active for this generation.');
    }
  }
}

function errorCode(message: string) {
  if (message.includes('spoken words') || message.includes('script within')) return 'SCRIPT_PREFLIGHT_FAILED';
  if (message.includes('voiceover is') || message.includes('duration')) return 'TTS_DURATION_OUT_OF_RANGE';
  if (message.includes('ElevenLabs')) return 'PROVIDER_TTS_FAILED';
  if (message.includes('Gemini')) return 'PROVIDER_SCRIPT_FAILED';
  return 'GENERATION_FAILED';
}

export async function failGeneration(input: {
  workspaceId: string;
  reelId: string;
  jobId: string;
  step: GenerationStep | null;
  error: unknown;
  expectedStatuses?: string[];
}) {
  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const rawMessage = input.error instanceof Error ? input.error.message : 'Reel generation failed.';
  const message = rawMessage
    .replace(/AIza[0-9A-Za-z_-]{20,}/g, '[redacted]')
    .replace(/xi-api-key[=: ]+[^\s,;]+/gi, 'xi-api-key=[redacted]')
    .slice(0, 500);
  const now = new Date();
  const set: Record<string, unknown> = {
    status: 'failed',
    currentStep: null,
    completedAt: now,
    updatedAt: now,
    error: { code: errorCode(message), message, retryable: false },
  };
  if (input.step) {
    set['steps.$[step].status'] = 'failed';
    set['steps.$[step].completedAt'] = now;
  }
  const jobFilter: Record<string, unknown> = { _id: toObjectId(input.jobId), workspaceId };
  if (input.expectedStatuses) jobFilter.status = { $in: input.expectedStatuses };
  const jobUpdate = await db.collection('generation_jobs').updateOne(
    jobFilter,
    { $set: set },
    input.step ? { arrayFilters: [{ 'step.name': input.step }] } : {},
  );
  if (input.expectedStatuses && !jobUpdate.modifiedCount) return;
  await db.collection('reels').updateOne(
    { _id: toObjectId(input.reelId), workspaceId },
    { $set: { status: 'failed', updatedAt: now } },
  );
}

export async function cancelWorkspaceGenerationJob(workspaceIdValue: string, jobIdValue: string) {
  if (!ObjectId.isValid(jobIdValue)) return null;
  const db = await getMongoDb();
  const workspaceId = toObjectId(workspaceIdValue);
  const jobId = toObjectId(jobIdValue);
  const jobs = db.collection('generation_jobs');
  const job = await jobs.findOne({ _id: jobId, workspaceId });
  if (!job) return null;

  const now = new Date();
  const cancelled = await jobs.updateOne(
    { _id: jobId, workspaceId, status: { $in: ['queued', 'running'] } },
    {
      $set: {
        status: 'cancelled',
        currentStep: null,
        completedAt: now,
        updatedAt: now,
        error: { code: 'JOB_CANCELLED', message: 'Generation was cancelled by a workspace member.', retryable: false },
      },
    },
  );
  if (cancelled.modifiedCount) {
    await db.collection('reels').updateOne(
      { _id: job.reelId, workspaceId, currentJobId: jobId, status: 'generating' },
      { $set: { status: 'failed', updatedAt: now } },
    );
  }
  return jobs.findOne({ _id: jobId, workspaceId });
}

export async function claimWorkspaceGenerationJob(workspaceIdValue: string, jobIdValue: string) {
  if (!ObjectId.isValid(jobIdValue)) return false;
  const now = new Date();
  const result = await (await getMongoDb()).collection('generation_jobs').updateOne(
    { _id: toObjectId(jobIdValue), workspaceId: toObjectId(workspaceIdValue), status: 'queued' },
    { $set: { status: 'running', startedAt: now, updatedAt: now } },
  );
  return result.modifiedCount > 0;
}

export async function getWorkspaceGenerationInput(workspaceIdValue: string, jobIdValue: string) {
  if (!ObjectId.isValid(jobIdValue)) return null;
  const db = await getMongoDb();
  const workspaceId = toObjectId(workspaceIdValue);
  const jobId = toObjectId(jobIdValue);
  let job = await db.collection('generation_jobs').findOne({ _id: jobId, workspaceId });
  if (!job || !['queued', 'running'].includes(String(job.status))) return null;

  const reel = await db.collection('reels').findOne({ _id: job.reelId, workspaceId, currentJobId: jobId, status: 'generating' });
  if (!reel) return null;

  if (typeof job.mediaId !== 'string' || !job.mediaId) {
    await db.collection('generation_jobs').updateOne(
      { _id: jobId, workspaceId, mediaId: { $exists: false } },
      { $set: { mediaId: randomUUID() } },
    );
    job = await db.collection('generation_jobs').findOne({ _id: jobId, workspaceId });
    if (!job) return null;
  }

  const prompt = job.promptSnapshot || {};
  const voice = job.voiceProfileSnapshot || {};
  if (job.mode === 'render_only') {
    if (!ObjectId.isValid(String(job.revisionId || '')) || !ObjectId.isValid(String(job.reusedAudioAssetId || ''))) {
      throw new Error('Scene render job is missing its saved revision or audio reference.');
    }
    const [revision, audioAsset] = await Promise.all([
      db.collection('reel_revisions').findOne({ _id: job.revisionId, reelId: reel._id, workspaceId }),
      db.collection('media_assets').findOne({ _id: job.reusedAudioAssetId, reelId: reel._id, workspaceId, kind: 'audio', deletedAt: null }),
    ]);
    if (!revision || !audioAsset || !Array.isArray(revision.scenes)) {
      throw new Error('Scene render job could not load its saved storyboard and narration.');
    }
    const scenes = revision.scenes.map((scene: Record<string, any>, index: number) => ({
      heading: String(scene.heading || ''),
      narration: String(scene.narration || ''),
      onScreenText: String(scene.onScreenText || ''),
      visualType: scene.visualType,
      visualLabels: Array.isArray(scene.visualLabels) ? scene.visualLabels : [],
      sceneId: String(scene.sceneId || `scene-${index + 1}`),
      startSeconds: Number(scene.startSeconds || 0),
      endSeconds: Number(scene.endSeconds || 0),
    })) as TimedScene[];
    return {
      topic: String(prompt.topic || reel.topic || ''),
      audience: String(prompt.audience || reel.audience || DEFAULT_AUDIENCE),
      tone: String(prompt.tone || reel.tone || DEFAULT_TONE),
      voiceId: typeof voice.providerVoiceId === 'string' ? voice.providerVoiceId : '',
      voiceSelection: typeof voice.profileKey === 'string' ? voice.profileKey : '',
      userId: String(job.requestedBy),
      workspaceId: workspaceIdValue,
      reelId: String(job.reelId),
      jobId: jobIdValue,
      mediaId: String(job.mediaId),
      mode: 'render_only' as const,
      renderOnly: {
        revisionId: String(revision._id),
        title: String(revision.title || reel.title || 'Untitled Reel'),
        script: String(revision.script || ''),
        scenes,
        durationSeconds: Number(revision.actualDurationSeconds || 0),
        audioAsset: {
          mediaId: String(audioAsset.mediaId),
          provider: String(audioAsset.storage?.provider || 'local'),
          objectKey: typeof audioAsset.storage?.objectKey === 'string' ? audioAsset.storage.objectKey : null,
        },
      },
    };
  }
  if (typeof prompt.topic !== 'string' || typeof prompt.audience !== 'string' || typeof prompt.tone !== 'string'
    || typeof voice.providerVoiceId !== 'string' || typeof voice.profileKey !== 'string') {
    throw new Error('Generation job is missing its saved prompt or voice settings.');
  }
  const savedPlan = job.planSnapshot as ReelPlan | undefined;
  return {
    topic: prompt.topic,
    generationPrompt: typeof prompt.generationPrompt === 'string' ? prompt.generationPrompt : prompt.topic,
    ...(savedPlan ? { approvedPlan: savedPlan } : {}),
    audience: prompt.audience,
    tone: prompt.tone,
    voiceId: voice.providerVoiceId,
    voiceSelection: voice.profileKey,
    revisionInstructions: typeof prompt.revisionInstructions === 'string' ? prompt.revisionInstructions : undefined,
    userId: String(job.requestedBy),
    workspaceId: workspaceIdValue,
    reelId: String(job.reelId),
    jobId: jobIdValue,
    mediaId: String(job.mediaId),
    mode: 'full' as const,
  };
}

export async function importLegacyReels(input: {
  workspaceId: string;
  userId: string;
  projects: LegacyReelInput[];
}) {
  await ensureReelIndexes();
  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const reels = db.collection('reels');
  const revisions = db.collection('reel_revisions');
  let imported = 0;
  let alreadyPresent = 0;

  for (const project of input.projects) {
    const mediaFiles: LocalMediaInput[] = [];
    for (const kind of ['audio', 'video'] as const) {
      const filePath = getLegacyMediaPath(project.id, kind);
      if (!filePath) continue;
      const fileInfo = await stat(filePath).catch(() => null);
      if (!fileInfo) continue;
      mediaFiles.push({
        mediaId: project.id,
        kind,
        filePath,
        durationSeconds: project.durationSeconds,
        contentType: kind === 'audio' ? 'audio/mpeg' : 'video/mp4',
        ...(kind === 'video' ? { width: 1080, height: 1920, codec: 'h264' } : { codec: 'mp3' }),
      });
    }

    let reel = await reels.findOne({ workspaceId, legacyId: project.id });
    if (reel?.legacyImportStatus === 'complete') {
      alreadyPresent += 1;
      continue;
    }

    const now = new Date();
    const createdAtValue = new Date(project.createdAt);
    const createdAt = Number.isNaN(createdAtValue.getTime()) ? now : createdAtValue;
    const reelId = reel ? new ObjectId(String(reel._id)) : new ObjectId();
    let revisionId = reel?.currentRevisionId && ObjectId.isValid(String(reel.currentRevisionId))
      ? new ObjectId(String(reel.currentRevisionId))
      : new ObjectId();

    if (!reel) {
      try {
        await reels.insertOne({
          _id: reelId,
          workspaceId,
          createdBy: input.userId,
          legacyId: project.id,
          legacyImportStatus: 'importing',
          legacyImportExpectedMedia: mediaFiles.map((file) => file.kind),
          title: project.title,
          topic: project.topic,
          audience: project.audience || 'Indian school and early college students',
          tone: project.tone || 'clear, friendly, and engaging',
          language: 'en-IN',
          targetDurationSeconds: { min: 60, max: 90 },
          aspectRatio: '9:16',
          status: mediaFiles.some((file) => file.kind === 'video') ? 'needs_review' : 'needs_media',
          currentRevisionId: revisionId,
          currentJobId: null,
          createdAt,
          updatedAt: now,
          archivedAt: null,
        });
        reel = await reels.findOne({ _id: reelId, workspaceId });
      } catch (error) {
        if (isDuplicateKey(error)) {
          const concurrentImport = await reels.findOne({ workspaceId, legacyId: project.id });
          if (concurrentImport?.legacyImportStatus === 'complete') {
            alreadyPresent += 1;
            continue;
          }
        }
        throw error;
      }
    }

    if (!reel) throw new Error('Could not initialize the legacy Reel import.');

    let revision = await revisions.findOne({ _id: revisionId, workspaceId, reelId });
    if (!revision) {
      revision = await revisions.find({ workspaceId, reelId, legacyImported: true })
        .sort({ version: -1 })
        .limit(1)
        .next();
      if (revision) revisionId = new ObjectId(String(revision._id));
    }
    if (revision && revision.legacyImported !== true) {
      await revisions.updateOne(
        { _id: revisionId, workspaceId, reelId },
        { $set: { legacyImported: true } },
      );
      revision = { ...revision, legacyImported: true };
    }

    const savedExpectedMedia = Array.isArray(reel.legacyImportExpectedMedia)
      ? reel.legacyImportExpectedMedia.filter((kind: unknown): kind is 'audio' | 'video' => kind === 'audio' || kind === 'video')
      : [];
    const expectedMedia = [...new Set([
      ...savedExpectedMedia,
      ...mediaFiles.map((file) => file.kind),
    ])];

    const hasExpectedMedia = async (targetRevisionId: ObjectId) => {
      if (!expectedMedia.length) return true;
      const assets = await db.collection('media_assets').find({
        workspaceId,
        reelId,
        revisionId: targetRevisionId,
        mediaId: project.id,
        kind: { $in: expectedMedia },
        deletedAt: null,
      }).toArray();
      return expectedMedia.every((kind) => assets.some((asset) => asset.kind === kind));
    };

    if (reel.legacyImportStatus !== 'importing'
      && revision?.legacyImported === true
      && await hasExpectedMedia(revisionId)) {
      await reels.updateOne(
        { _id: reelId, workspaceId },
        {
          $set: {
            currentRevisionId: revisionId,
            legacyImportStatus: 'complete',
            legacyImportExpectedMedia: expectedMedia,
            legacyImportCompletedAt: reel.legacyImportCompletedAt || now,
          },
        },
      );
      alreadyPresent += 1;
      continue;
    }

    await reels.updateOne(
      { _id: reelId, workspaceId },
      {
        $set: {
          currentRevisionId: revisionId,
          legacyImportStatus: 'importing',
          legacyImportExpectedMedia: expectedMedia,
          updatedAt: now,
        },
      },
    );

    if (!revision) {
      const revisionDocument = {
        _id: revisionId,
        workspaceId,
        reelId,
        version: 1,
        generationJobId: null,
        promptSnapshot: {
          topic: project.topic,
          audience: project.audience || 'Indian school and early college students',
          tone: project.tone || 'clear, friendly, and engaging',
        },
        promptVersion: 'legacy-import',
        voiceProfileSnapshot: { provider: 'elevenlabs', providerVoiceId: null, modelId: null },
        title: project.title,
        script: project.script,
        scenes: project.scenes.map((scene, index) => ({ ...scene, sceneId: 'scene-' + (index + 1) })),
        sourceReferences: [],
        preflight: null,
        actualDurationSeconds: project.durationSeconds,
        review: { status: 'pending', reviewedBy: null, reviewedAt: null, comment: null },
        createdBy: input.userId,
        createdAt,
        legacyImported: true,
      };
      try {
        await revisions.insertOne(revisionDocument);
      } catch (error) {
        const concurrentRevision = await revisions.findOne({ _id: revisionId, workspaceId, reelId, legacyImported: true });
        if (!isDuplicateKey(error) || !concurrentRevision) throw error;
      }
    }

    await createMediaAssetRecords({
      workspaceId: input.workspaceId,
      reelId: reelId.toHexString(),
      revisionId: revisionId.toHexString(),
      jobId: null,
      files: mediaFiles,
    });

    if (!await hasExpectedMedia(revisionId)) {
      throw new Error('Legacy Reel import is incomplete because one or more media assets were not saved.');
    }

    await reels.updateOne(
      { _id: reelId, workspaceId },
      {
        $set: {
          currentRevisionId: revisionId,
          status: expectedMedia.includes('video') ? 'needs_review' : 'needs_media',
          legacyImportStatus: 'complete',
          legacyImportExpectedMedia: expectedMedia,
          legacyImportCompletedAt: new Date(),
          updatedAt: new Date(),
        },
      },
    );
    imported += 1;
  }

  return { imported, alreadyPresent };
}
const DEFAULT_AUDIENCE = 'Indian school and early college students';
const DEFAULT_TONE = 'clear, friendly, and engaging';
const DEFAULT_DURATION = { min: 60, max: 90 };

export type ReelDraftInput = {
  workspaceId: string;
  userId: string;
  topic: string;
  title: string;
  audience: string;
  tone: string;
};

export async function createWorkspaceReelDraft(input: ReelDraftInput) {
  await ensureReelIndexes();
  const db = await getMongoDb();
  const now = new Date();
  const reelId = new ObjectId();
  const reel = {
    _id: reelId,
    workspaceId: toObjectId(input.workspaceId),
    createdBy: input.userId,
    title: input.title,
    topic: input.topic,
    audience: input.audience,
    tone: input.tone,
    language: 'en-IN',
    targetDurationSeconds: DEFAULT_DURATION,
    aspectRatio: '9:16',
    status: 'draft',
    currentRevisionId: null,
    currentJobId: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
  };
  await db.collection('reels').insertOne(reel);
  return serializeDraftSummary(reel);
}

export async function createDraftGenerationRecords(input: {
  workspaceId: string;
  userId: string;
  reelId: string;
  idempotencyKey: string;
  voiceProfileId: string;
}) {
  await ensureReelIndexes();
  if (!ObjectId.isValid(input.reelId) || !ObjectId.isValid(input.voiceProfileId)) return { kind: 'not_found' as const };
  const key = input.idempotencyKey.trim();
  if (!key || key.length > 128) return { kind: 'invalid_key' as const };

  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const reelId = toObjectId(input.reelId);
  const voiceProfileId = toObjectId(input.voiceProfileId);
  const jobs = db.collection('generation_jobs');
  const existing = await jobs.findOne({ workspaceId, idempotencyKey: key });
  if (existing) {
    if (String(existing.reelId) !== input.reelId) return { kind: 'key_conflict' as const };
    return { kind: 'existing' as const, reelId: String(existing.reelId), jobId: String(existing._id), status: String(existing.status) };
  }

  const voice = await db.collection('voice_profiles').findOne({
    _id: voiceProfileId,
    workspaceId,
    provider: 'elevenlabs',
    enabled: true,
    approvalStatus: 'approved',
    providerVoiceId: { $type: 'string', $ne: '' },
  });
  if (!voice) return { kind: 'voice_unavailable' as const };

  const reels = db.collection('reels');
  const reel = await reels.findOne({ _id: reelId, workspaceId });
  if (!reel) return { kind: 'not_found' as const };
  const retryableDraft = reel.status === 'draft' || (reel.status === 'failed' && !reel.currentRevisionId);
  if (!retryableDraft || reel.currentRevisionId) return { kind: 'not_revisionable' as const };

  const now = new Date();
  const jobId = new ObjectId();
  const modelId = String(voice.supportedModels?.[0] || process.env.ELEVENLABS_MODEL_ID || 'eleven_multilingual_v2');
  const job = {
    _id: jobId,
    workspaceId,
    reelId,
    mediaId: randomUUID(),
    revisionId: null,
    requestedBy: input.userId,
    idempotencyKey: key,
    status: 'queued',
    currentStep: null,
    steps: GENERATION_STEPS.map((name) => ({ name, status: 'pending', attempts: 0, startedAt: null, completedAt: null, artifactIds: [] })),
    promptSnapshot: { topic: reel.topic, audience: reel.audience, tone: reel.tone },
    voiceProfileSnapshot: {
      profileKey: String(voice.profileKey),
      provider: String(voice.provider),
      providerVoiceId: String(voice.providerVoiceId),
      modelId,
    },
    providerRequestIds: { gemini: null, elevenlabs: null },
    usage: { geminiInputTokens: null, geminiOutputTokens: null, geminiTokens: null, geminiPlanAttempts: null, elevenlabsCharacters: null, estimatedCost: null, currency: null, costEstimateComplete: false },
    preflight: null,
    error: null,
    createdAt: now,
    startedAt: null,
    completedAt: null,
    updatedAt: now,
  };

  try {
    await jobs.insertOne(job);
  } catch (error) {
    if (isDuplicateKey(error)) {
      const concurrent = await jobs.findOne({ workspaceId, idempotencyKey: key });
      if (concurrent && String(concurrent.reelId) === input.reelId) {
        return { kind: 'existing' as const, reelId: String(concurrent.reelId), jobId: String(concurrent._id), status: String(concurrent.status) };
      }
      if (concurrent) return { kind: 'key_conflict' as const };
    }
    throw error;
  }

  const updated = await reels.updateOne(
    { _id: reelId, workspaceId, status: reel.status, currentRevisionId: null },
    { $set: { status: 'generating', currentJobId: jobId, updatedAt: now } },
  );
  if (!updated.matchedCount) {
    await jobs.deleteOne({ _id: jobId, workspaceId });
    return { kind: 'not_revisionable' as const };
  }
  return { kind: 'created' as const, reelId: input.reelId, jobId: jobId.toHexString(), status: 'queued' };
}

type ReelCursor = { date: Date; id: ObjectId };

function decodeReelCursor(value: string, dateField: 'createdAt' | 'updatedAt' = 'updatedAt'): ReelCursor {
  if (!/^[A-Za-z0-9_-]{1,512}$/.test(value)) throw new Error('Invalid cursor.');
  try {
    const decoded = JSON.parse(Buffer.from(value, 'base64url').toString('utf8')) as Record<string, unknown>;
    const date = new Date(String(decoded[dateField] || ''));
    const id = String(decoded.id || '');
    if (Number.isNaN(date.getTime()) || !ObjectId.isValid(id)) throw new Error('Invalid cursor.');
    return { date, id: new ObjectId(id) };
  } catch {
    throw new Error('Invalid cursor.');
  }
}

function encodeReelCursor(reel: Record<string, any>, dateField: 'createdAt' | 'updatedAt' = 'updatedAt') {
  const date = reel[dateField] instanceof Date ? reel[dateField] : new Date(reel[dateField]);
  return Buffer.from(JSON.stringify({ [dateField]: date.toISOString(), id: String(reel._id) })).toString('base64url');
}

function serializeDraftSummary(reel: Record<string, any>) {
  return {
    id: String(reel._id),
    title: String(reel.title || reel.topic || 'Untitled Reel'),
    topic: String(reel.topic || ''),
    audience: String(reel.audience || DEFAULT_AUDIENCE),
    tone: String(reel.tone || DEFAULT_TONE),
    language: String(reel.language || 'en-IN'),
    targetDurationSeconds: reel.targetDurationSeconds || DEFAULT_DURATION,
    aspectRatio: String(reel.aspectRatio || '9:16'),
    status: String(reel.status || 'draft'),
    currentRevisionId: reel.currentRevisionId ? String(reel.currentRevisionId) : null,
    createdBy: String(reel.createdBy || ''),
    createdAt: isoDate(reel.createdAt),
    updatedAt: isoDate(reel.updatedAt),
  };
}

export async function listWorkspaceReelPage(input: {
  workspaceId: string;
  limit: number;
  cursor?: string | null;
  status?: string | null;
}) {
  await ensureReelIndexes();
  const db = await getMongoDb();
  const query: Record<string, any> = {
    workspaceId: toObjectId(input.workspaceId),
    status: input.status ? input.status : { $ne: 'archived' },
  };
  if (input.cursor) {
    const cursor = decodeReelCursor(input.cursor, 'updatedAt');
    query.$or = [
      { updatedAt: { $lt: cursor.date } },
      { updatedAt: cursor.date, _id: { $lt: cursor.id } },
    ];
  }
  const found = await db.collection('reels').find(query)
    .sort({ updatedAt: -1, _id: -1 })
    .limit(input.limit + 1)
    .toArray();
  const hasMore = found.length > input.limit;
  const page = found.slice(0, input.limit);
  return {
    reels: page.map(serializeDraftSummary),
    nextCursor: hasMore && page.length ? encodeReelCursor(page[page.length - 1]) : null,
  };
}

export async function updateWorkspaceReelDraft(input: {
  workspaceId: string;
  reelId: string;
  changes: Partial<Pick<ReelDraftInput, 'title' | 'topic' | 'audience' | 'tone'>>;
}) {
  if (!ObjectId.isValid(input.reelId)) return 'not_found' as const;
  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const reelId = toObjectId(input.reelId);
  const existing = await db.collection('reels').findOne({ _id: reelId, workspaceId });
  if (!existing) return 'not_found' as const;
  if (existing.status !== 'draft' || existing.currentRevisionId) return 'conflict' as const;
  const changes: Record<string, unknown> = { ...input.changes, updatedAt: new Date() };
  const result = await db.collection('reels').updateOne(
    { _id: reelId, workspaceId, status: 'draft', currentRevisionId: null },
    { $set: changes },
  );
  return result.matchedCount ? 'ok' as const : 'conflict' as const;
}

export async function getWorkspaceReelRevisionSummaries(workspaceIdValue: string, reelIdValue: string) {
  if (!ObjectId.isValid(reelIdValue)) return null;
  const workspaceId = toObjectId(workspaceIdValue);
  const reelId = toObjectId(reelIdValue);
  const db = await getMongoDb();
  const reel = await db.collection('reels').findOne({ _id: reelId, workspaceId }, { projection: { _id: 1 } });
  if (!reel) return null;
  const revisions = await db.collection('reel_revisions').find({ workspaceId, reelId })
    .sort({ version: -1 })
    .limit(50)
    .toArray();
  return revisions.map((revision) => ({
    id: String(revision._id),
    version: Number(revision.version || 0),
    title: String(revision.title || ''),
    createdAt: isoDate(revision.createdAt),
    createdBy: String(revision.createdBy || ''),
    actualDurationSeconds: typeof revision.actualDurationSeconds === 'number' ? revision.actualDurationSeconds : null,
    estimatedDurationSeconds: typeof revision.preflight?.estimatedDurationSeconds === 'number'
      ? revision.preflight.estimatedDurationSeconds
      : null,
    review: revision.review ? {
      status: String(revision.review.status || 'pending'),
      reviewedBy: revision.review.reviewedBy ? String(revision.review.reviewedBy) : null,
      reviewedAt: isoDate(revision.review.reviewedAt) || null,
      comment: typeof revision.review.comment === 'string' ? revision.review.comment : null,
    } : null,
  }));
}

export async function listApprovedWorkspaceVoices(input: { workspaceId: string; configuredBy: string }) {
  await ensureReelIndexes();
  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const collection = db.collection('voice_profiles');
  const now = new Date();
  const configured = [
    {
      profileKey: 'indian-female',
      displayName: 'Indian female narrator',
      gender: 'female',
      envVoiceId: process.env.ELEVENLABS_INDIAN_FEMALE_VOICE_ID?.trim() || '',
    },
    {
      profileKey: 'indian-male',
      displayName: 'Indian male narrator',
      gender: 'male',
      envVoiceId: process.env.ELEVENLABS_INDIAN_MALE_VOICE_ID?.trim() || '',
    },
  ];

  for (const profile of configured) {
    const validVoiceId = /^[A-Za-z0-9_-]{4,128}$/.test(profile.envVoiceId);
    if (!validVoiceId) {
      await collection.updateOne(
        { workspaceId, profileKey: profile.profileKey, sourceType: 'environment' },
        { $set: { enabled: false, updatedAt: now } },
      );
      continue;
    }
    await collection.updateOne(
      { workspaceId, profileKey: profile.profileKey },
      {
        $set: {
          displayName: profile.displayName,
          provider: 'elevenlabs',
          providerVoiceId: profile.envVoiceId,
          sourceType: 'environment',
          language: 'en-IN',
          accent: 'Indian English',
          gender: profile.gender,
          supportedModels: [process.env.ELEVENLABS_MODEL_ID?.trim() || 'eleven_multilingual_v2'],
          estimatedWordsPerMinute: 141,
          approvalStatus: 'approved',
          approvalSource: 'team_configuration',
          enabled: true,
          updatedAt: now,
        },
        $setOnInsert: {
          _id: new ObjectId(),
          workspaceId,
          profileKey: profile.profileKey,
          createdBy: input.configuredBy,
          createdAt: now,
        },
      },
      { upsert: true },
    );
  }

  const profiles = await collection.find({
    workspaceId,
    enabled: true,
    approvalStatus: 'approved',
    providerVoiceId: { $type: 'string', $ne: '' },
  })
    .sort({ gender: 1, displayName: 1 })
    .toArray();
  return profiles.map((profile) => ({
    id: String(profile._id),
    profileKey: String(profile.profileKey),
    displayName: String(profile.displayName),
    provider: String(profile.provider),
    language: String(profile.language),
    accent: String(profile.accent),
    gender: String(profile.gender),
    supportedModels: Array.isArray(profile.supportedModels) ? profile.supportedModels : [],
    estimatedWordsPerMinute: Number(profile.estimatedWordsPerMinute || 141),
    approvalStatus: 'approved' as const,
  }));
}

function getLegacyMediaPath(mediaId: string, kind: 'audio' | 'video') {
  return getPrivateMediaPath(mediaId, kind);
}

function isoDate(value: unknown) {
  if (value instanceof Date) return value.toISOString();
  if (typeof value === 'string') return value;
  return '';
}

function serializeReel(reel: Record<string, any>, revision: Record<string, any> | null, assets: Record<string, any>[], job?: Record<string, any> | null) {
  const activeAssets = reel.status === 'deleting' ? [] : assets.filter((asset) => !asset.deletedAt);
  const currentRevisionId = revision?._id ? String(revision._id) : null;
  const currentRevisionAssets = currentRevisionId
    ? activeAssets.filter((asset) => String(asset.revisionId) === currentRevisionId)
    : [];
  const reusedAudioId = revision?.reusedAudioAssetId ? String(revision.reusedAudioAssetId) : null;
  const audio = currentRevisionAssets.find((asset) => asset.kind === 'audio')
    || (reusedAudioId ? activeAssets.find((asset) => String(asset._id) === reusedAudioId && asset.kind === 'audio') : undefined);
  const video = currentRevisionAssets.find((asset) => asset.kind === 'video');
  const mediaReports = activeAssets.map((asset) => ({
    id: String(asset._id),
    kind: asset.kind,
    revisionId: asset.revisionId ? String(asset.revisionId) : null,
    storageProvider: String(asset.storage?.provider || 'local'),
    contentType: String(asset.contentType || 'application/octet-stream'),
    byteSize: Number(asset.byteSize || 0),
    sha256: String(asset.sha256 || ''),
    durationSeconds: typeof asset.durationSeconds === 'number' ? asset.durationSeconds : null,
    width: typeof asset.width === 'number' ? asset.width : null,
    height: typeof asset.height === 'number' ? asset.height : null,
    codec: typeof asset.codec === 'string' ? asset.codec : null,
    url: '/api/media/' + asset.mediaId + '?kind=' + asset.kind,
    createdAt: isoDate(asset.createdAt),
  }));
  const scenes = Array.isArray(revision?.scenes) ? revision.scenes.map((scene: Record<string, any>, index: number) => ({
    heading: String(scene.heading || ''),
    narration: String(scene.narration || ''),
    onScreenText: String(scene.onScreenText || ''),
    visualType: scene.visualType,
    visualLabels: Array.isArray(scene.visualLabels) ? scene.visualLabels : [],
    startSeconds: typeof scene.startSeconds === 'number' ? scene.startSeconds : 0,
    endSeconds: typeof scene.endSeconds === 'number' ? scene.endSeconds : 0,
    sceneId: scene.sceneId || `scene-${index + 1}`,
  })) : [];

  return {
    id: String(reel._id),
    title: String(revision?.title || reel.title || reel.topic || 'Untitled Reel'),
    script: String(revision?.script || ''),
    topic: String(reel.topic || ''),
    audience: String(reel.audience || ''),
    tone: String(reel.tone || ''),
    language: String(reel.language || 'en-IN'),
    targetDurationSeconds: reel.targetDurationSeconds || DEFAULT_DURATION,
    aspectRatio: String(reel.aspectRatio || '9:16'),
    scenes,
    durationSeconds: Number(revision?.actualDurationSeconds || revision?.preflight?.estimatedDurationSeconds || 0),
    audioUrl: audio ? `/api/media/${audio.mediaId}?kind=audio` : '',
    videoUrl: video ? '/api/media/' + video.mediaId + '?kind=video' : '',
    mediaAssets: mediaReports,
    createdAt: isoDate(reel.createdAt),
    updatedAt: isoDate(reel.updatedAt),
    status: String(reel.status || 'draft'),
    revisionId: revision?._id ? String(revision._id) : null,
    review: revision?.review ? {
      status: String(revision.review.status),
      reviewedBy: revision.review.reviewedBy ? String(revision.review.reviewedBy) : null,
      reviewedAt: isoDate(revision.review.reviewedAt) || null,
      comment: typeof revision.review.comment === 'string' ? revision.review.comment : null,
    } : null,
    jobId: job?._id ? String(job._id) : null,
  };
}

export async function listWorkspaceReels(workspaceIdValue: string, options: { limit: number; cursor?: string | null }) {
  await ensureReelIndexes();
  const db = await getMongoDb();
  const workspaceId = toObjectId(workspaceIdValue);
  const filter: Record<string, any> = { workspaceId, status: { $ne: 'archived' } };
  if (options.cursor) {
    const cursor = decodeReelCursor(options.cursor, 'createdAt');
    filter.$or = [
      { createdAt: { $lt: cursor.date } },
      { createdAt: cursor.date, _id: { $lt: cursor.id } },
    ];
  }
  const [found, totalCount] = await Promise.all([
    db.collection('reels').find(filter)
      .sort({ createdAt: -1, _id: -1 })
      .limit(options.limit + 1)
      .toArray(),
    db.collection('reels').countDocuments({ workspaceId, status: { $ne: 'archived' } }),
  ]);
  const hasMore = found.length > options.limit;
  const reels = found.slice(0, options.limit);
  const nextCursor = hasMore && reels.length ? encodeReelCursor(reels[reels.length - 1], 'createdAt') : null;
  if (!reels.length) return { reels: [], nextCursor: null, totalCount };

  const reelIds = reels.map((reel) => reel._id);
  const revisionIds = reels.map((reel) => reel.currentRevisionId).filter(Boolean);
  const jobIds = reels.map((reel) => reel.currentJobId).filter(Boolean);
  const [revisions, assets, jobs] = await Promise.all([
    revisionIds.length ? db.collection('reel_revisions').find({ workspaceId, _id: { $in: revisionIds } }).toArray() : [],
    db.collection('media_assets').find({ workspaceId, reelId: { $in: reelIds }, deletedAt: null }).toArray(),
    jobIds.length ? db.collection('generation_jobs').find({ workspaceId, _id: { $in: jobIds } }).toArray() : [],
  ]);
  const revisionById = new Map(revisions.map((revision) => [String(revision._id), revision]));
  const assetsByReel = new Map<string, Record<string, any>[]>();
  for (const asset of assets) {
    const key = String(asset.reelId);
    assetsByReel.set(key, [...(assetsByReel.get(key) || []), asset]);
  }
  const jobById = new Map(jobs.map((job) => [String(job._id), job]));

  return {
    reels: reels.map((reel) => serializeReel(
      reel,
      reel.currentRevisionId ? revisionById.get(String(reel.currentRevisionId)) || null : null,
      assetsByReel.get(String(reel._id)) || [],
      reel.currentJobId ? jobById.get(String(reel.currentJobId)) || null : null,
    )),
    nextCursor,
    totalCount,
  };
}

export async function getWorkspaceReel(workspaceIdValue: string, reelIdValue: string) {
  if (!ObjectId.isValid(reelIdValue)) return null;
  const db = await getMongoDb();
  const workspaceId = toObjectId(workspaceIdValue);
  const reelId = toObjectId(reelIdValue);
  const reel = await db.collection('reels').findOne({ _id: reelId, workspaceId });
  if (!reel) return null;

  const [revision, job, assets, latestChangeRequest] = await Promise.all([
    reel.currentRevisionId
      ? db.collection('reel_revisions').findOne({ _id: reel.currentRevisionId, reelId, workspaceId })
      : null,
    reel.currentJobId
      ? db.collection('generation_jobs').findOne({ _id: reel.currentJobId, reelId, workspaceId })
      : null,
    db.collection('media_assets').find({ reelId, workspaceId, deletedAt: null }).toArray(),
    db.collection('reel_revisions').find({ workspaceId, reelId, 'review.status': 'changes_requested' })
      .sort({ version: -1 })
      .limit(1)
      .next(),
  ]);
  return {
    ...serializeReel(reel, revision, assets, job),
    latestChangeRequest: typeof latestChangeRequest?.review?.comment === 'string'
      ? latestChangeRequest.review.comment
      : null,
  };
}

export async function deleteWorkspaceReel(workspaceIdValue: string, reelIdValue: string) {
  await ensureReelIndexes();
  if (!ObjectId.isValid(reelIdValue)) return { status: 'not_found' as const };
  const db = await getMongoDb();
  const workspaceId = toObjectId(workspaceIdValue);
  const reelId = toObjectId(reelIdValue);
  const reels = db.collection('reels');
  let reel = await reels.findOne({ _id: reelId, workspaceId });
  if (!reel) return { status: 'not_found' as const };
  if (reel.status === 'generating') return { status: 'generation_active' as const };

  if (reel.status !== 'deleting') {
    const marked = await reels.updateOne(
      { _id: reelId, workspaceId, status: reel.status },
      { $set: { status: 'deleting', deleteStartedAt: new Date() } },
    );
    if (!marked.matchedCount) {
      reel = await reels.findOne({ _id: reelId, workspaceId });
      if (!reel) return { status: 'not_found' as const };
      if (reel.status === 'generating') return { status: 'generation_active' as const };
      if (reel.status !== 'deleting') return { status: 'retry' as const };
    }
  }

  const [assets, jobs] = await Promise.all([
    db.collection('media_assets').find({ workspaceId, reelId }).toArray(),
    db.collection('generation_jobs').find({ workspaceId, reelId }).toArray(),
  ]);
  const hasRemoteMedia = assets.some((asset) => asset.storage?.provider === 'r2');
  if (hasRemoteMedia && !hasR2StorageConfigured()) throw new Error('R2 configuration is required to delete this Reel media.');

  await Promise.all(assets.map(async (asset) => {
    if (asset.storage?.provider === 'r2') {
      if (typeof asset.storage.objectKey !== 'string' || !asset.storage.objectKey) {
        throw new Error('A Reel media object is missing its R2 object key.');
      }
      await removePrivateMediaObject(asset.storage.objectKey);
    } else if (asset.storage?.provider === 'local') {
      const filePath = getPrivateMediaPath(String(asset.mediaId || ''), asset.kind === 'audio' ? 'audio' : 'video');
      if (!filePath) throw new Error('A Reel media record has an invalid local media ID.');
      await unlink(filePath).catch((error) => {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      });
    } else {
      throw new Error('A Reel media record has an unsupported storage provider.');
    }
  }));

  await Promise.all(jobs.map(async (job) => {
    const jobId = String(job._id);
    await deleteGenerationArtifacts(jobId);
    await rm(getGenerationArtifactDirectory(jobId), { recursive: true, force: true });
  }));

  await Promise.all(jobs.map(async (job) => {
    await db.collection('generation_jobs').updateOne(
      { _id: job._id, workspaceId },
      { $set: { usageSnapshotted: true } },
    );
    await db.collection('usage_events').updateOne(
      { workspaceId, sourceJobId: job._id },
      { $set: {
        createdAt: job.createdAt,
        status: job.status,
        mode: job.mode === 'render_only' ? 'render_only' : 'full',
        usage: {
          geminiInputTokens: job.usage?.geminiInputTokens ?? null,
          geminiOutputTokens: job.usage?.geminiOutputTokens ?? null,
          geminiTokens: job.usage?.geminiTokens ?? null,
          elevenlabsCharacters: job.usage?.elevenlabsCharacters ?? null,
          estimatedCost: job.usage?.estimatedCost ?? null,
          currency: job.usage?.currency ?? null,
          costEstimateComplete: job.usage?.costEstimateComplete === true,
        },
      } },
      { upsert: true },
    );
  }));

  await db.collection('media_assets').deleteMany({ workspaceId, reelId });
  await db.collection('reel_revisions').deleteMany({ workspaceId, reelId });
  await db.collection('generation_jobs').deleteMany({ workspaceId, reelId });
  await reels.deleteOne({ _id: reelId, workspaceId, status: 'deleting' });
  return { status: 'deleted' as const };
}

export async function reviewWorkspaceRevision(input: {
  workspaceId: string;
  reelId: string;
  revisionId: string;
  reviewedBy: string;
  decision: 'approve' | 'request_changes';
  comment: string | null;
}) {
  if (!ObjectId.isValid(input.reelId) || !ObjectId.isValid(input.revisionId)) return { status: 'not_found' as const };

  const db = await getMongoDb();
  const workspaceId = toObjectId(input.workspaceId);
  const reelId = toObjectId(input.reelId);
  const revisionId = toObjectId(input.revisionId);
  const reel = await db.collection('reels').findOne({ _id: reelId, workspaceId });
  if (!reel) return { status: 'not_found' as const };
  if (!reel.currentRevisionId || String(reel.currentRevisionId) !== input.revisionId) return { status: 'not_current' as const };
  if (!['needs_review', 'ready'].includes(String(reel.status))) return { status: 'not_reviewable' as const };

  const now = new Date();
  const reviewStatus = input.decision === 'approve' ? 'approved' : 'changes_requested';
  const updated = await db.collection('reel_revisions').updateOne(
    { _id: revisionId, reelId, workspaceId, 'review.status': 'pending' },
    {
      $set: {
        'review.status': reviewStatus,
        'review.reviewedBy': input.reviewedBy,
        'review.reviewedAt': now,
        'review.comment': input.comment,
      },
    },
  );
  if (!updated.matchedCount) return { status: 'already_reviewed' as const };

  const reelStatus = input.decision === 'approve' ? 'ready' : 'draft';
  await db.collection('reels').updateOne(
    { _id: reelId, workspaceId, currentRevisionId: revisionId },
    { $set: { status: reelStatus, updatedAt: now } },
  );
  return {
    status: 'ok' as const,
    reelStatus,
    review: {
      status: reviewStatus,
      reviewedBy: input.reviewedBy,
      reviewedAt: now.toISOString(),
      comment: input.comment,
    },
  };
}
export async function getWorkspaceMediaAsset(workspaceIdValue: string, mediaId: string, kind: 'audio' | 'video') {
  if (!/^[0-9a-f-]{36}$/i.test(mediaId)) return null;
  const db = await getMongoDb();
  return db.collection('media_assets').findOne({
    workspaceId: toObjectId(workspaceIdValue),
    mediaId,
    kind,
    deletedAt: null,
  });
}

export async function getWorkspaceMediaAssetById(workspaceIdValue: string, reelIdValue: string, assetIdValue: string) {
  if (!ObjectId.isValid(reelIdValue) || !ObjectId.isValid(assetIdValue)) return null;
  const db = await getMongoDb();
  return db.collection('media_assets').findOne({
    _id: toObjectId(assetIdValue),
    workspaceId: toObjectId(workspaceIdValue),
    reelId: toObjectId(reelIdValue),
    deletedAt: null,
  });
}

export async function getWorkspaceGenerationJob(workspaceIdValue: string, jobIdValue: string) {
  if (!ObjectId.isValid(jobIdValue)) return null;
  const db = await getMongoDb();
  const workspaceId = toObjectId(workspaceIdValue);
  const jobId = toObjectId(jobIdValue);
  let job = await db.collection('generation_jobs').findOne({ _id: jobId, workspaceId });
  if (!job) {
    await db.collection('reels').updateOne(
      { workspaceId, currentJobId: jobId, status: 'generating' },
      { $set: { status: 'failed', updatedAt: new Date() } },
    );
    return null;
  }

  const staleAfterMs = 15 * 60 * 1000;
  // A queued job may be waiting behind Inngest concurrency limits; only claimed work can be stale.
  if (job.status === 'running' && Date.now() - new Date(job.updatedAt).getTime() > staleAfterMs) {
    const currentStep = job.currentStep;
    const stepName = GENERATION_STEPS.find((step) => currentStep === step) || null;
    await failGeneration({
      workspaceId: workspaceIdValue,
      reelId: String(job.reelId),
      jobId: jobIdValue,
      step: stepName,
      error: new Error('Generation was interrupted before completion.'),
      expectedStatuses: ['running'],
    });
    job = await db.collection('generation_jobs').findOne({ _id: jobId, workspaceId });
    if (!job) return null;
  }

  const steps = Array.isArray(job.steps) ? job.steps.map((step: Record<string, any>) => ({
    name: step.name,
    status: step.status,
    reused: step.reused === true,
    attempts: step.attempts,
    startedAt: isoDate(step.startedAt) || null,
    completedAt: isoDate(step.completedAt) || null,
  })) : [];

  return {
    id: String(job._id),
    reelId: String(job.reelId),
    revisionId: job.revisionId ? String(job.revisionId) : null,
    mode: job.mode === 'render_only' ? 'render_only' : 'full',
    status: job.status,
    currentStep: job.currentStep,
    progress: {
      completedSteps: steps.filter((step: Record<string, any>) => step.status === 'succeeded').length,
      totalSteps: steps.length,
    },
    steps,
    preflight: job.preflight || null,
    usage: job.usage,
    error: job.error || null,
    createdAt: isoDate(job.createdAt),
    startedAt: isoDate(job.startedAt) || null,
    completedAt: isoDate(job.completedAt) || null,
    updatedAt: isoDate(job.updatedAt),
  };
}
