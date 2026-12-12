import { NextResponse } from 'next/server';
import { createReelPlan, GeminiPlanGenerationError } from '@/lib/gemini';
import { beginGeminiUsageEvent, createWorkspacePlanPreview, finalizeGeminiUsageEvent } from '@/lib/reel-repository';
import { createRequestId, logApiFailure } from '@/lib/observability';
import { checkWorkspaceRateLimit, workspaceRateLimitResponse } from '@/lib/rate-limit';
import { getWorkspaceAccess, hasTrustedRequestOrigin, workspaceAccessError } from '@/lib/workspace';

export const runtime = 'nodejs';

export async function POST(request: Request) {
  const requestId = createRequestId();
  if (!hasTrustedRequestOrigin(request)) {
    return NextResponse.json({ error: 'UNTRUSTED_ORIGIN', message: 'Request origin was not accepted.', requestId }, { status: 403 });
  }

  const access = await getWorkspaceAccess(new Headers(request.headers), requestId, '/api/generate/preview POST');
  if (access.status !== 'ok') return workspaceAccessError(access, requestId);
  if (access.context.role === 'reviewer') {
    return NextResponse.json({ error: 'ROLE_NOT_ALLOWED', message: 'Reviewers cannot prepare Reel scripts.', requestId }, { status: 403 });
  }

  const rateLimit = await checkWorkspaceRateLimit({
    workspaceId: access.context.workspace.id,
    userId: access.context.user.id,
    action: 'script_preview',
    limit: 5,
    windowMs: 10 * 60 * 1000,
  }, requestId);
  if (rateLimit.status !== 'allowed') return workspaceRateLimitResponse(rateLimit, requestId);

  let body: Record<string, unknown>;
  try {
    body = await request.json() as Record<string, unknown>;
  } catch {
    return NextResponse.json({ error: 'VALIDATION_ERROR', message: 'Enter a valid JSON request.', requestId }, { status: 400 });
  }

  const topic = typeof body.topic === 'string' ? body.topic.trim() : '';
  const generationPrompt = typeof body.generationPrompt === 'string' ? body.generationPrompt.trim() : '';
  const audience = typeof body.audience === 'string' ? body.audience.trim() : '';
  const tone = typeof body.tone === 'string' ? body.tone.trim() : '';
  if (topic.length < 4 || topic.length > 800
    || generationPrompt.length < 4 || generationPrompt.length > 800
    || audience.length < 1 || audience.length > 200
    || tone.length < 1 || tone.length > 200) {
    return NextResponse.json({
      error: 'VALIDATION_ERROR',
      message: 'Check the idea, finalized prompt, audience, and tone, then try again.',
      requestId,
    }, { status: 400 });
  }

  const model = process.env.GEMINI_MODEL || 'gemini-3.5-flash-lite';
  if (!process.env.GEMINI_API_KEY) {
    return NextResponse.json({
      error: 'SCRIPT_PREVIEW_UNAVAILABLE',
      message: 'Gemini is not configured. Add the API key and try again.',
      requestId,
    }, { status: 503 });
  }

  let usageEventId: string;
  try {
    usageEventId = await beginGeminiUsageEvent({
      workspaceId: access.context.workspace.id,
      requestId,
      sourceType: 'script_preview',
      model,
    });
  } catch (error) {
    logApiFailure(requestId, '/api/generate/preview usage reservation', error);
    return NextResponse.json({
      error: 'SCRIPT_PREVIEW_USAGE_UNAVAILABLE',
      message: 'Usage tracking is temporarily unavailable, so Gemini was not called. Please try again.',
      requestId,
    }, { status: 503 });
  }

  let plan: Awaited<ReturnType<typeof createReelPlan>>;
  try {
    const wordsPerMinute = Number(process.env.ELEVENLABS_ESTIMATED_WORDS_PER_MINUTE || 141);
    plan = await createReelPlan(generationPrompt, audience, tone, wordsPerMinute);
  } catch (error) {
    try {
      await finalizeGeminiUsageEvent({
        workspaceId: access.context.workspace.id,
        eventId: usageEventId,
        status: 'failed',
        ...(error instanceof GeminiPlanGenerationError
          ? error.usage
          : { geminiInputTokens: null, geminiOutputTokens: null, geminiTokens: null, usageComplete: false }),
      });
    } catch (usageError) {
      logApiFailure(requestId, '/api/generate/preview usage finalization', usageError);
      return NextResponse.json({
        error: 'SCRIPT_PREVIEW_USAGE_UNAVAILABLE',
        message: 'The script could not be prepared and its usage record is still pending. Please try again later.',
        requestId,
      }, { status: 503 });
    }

    if (error instanceof GeminiPlanGenerationError) {
      logApiFailure(requestId, '/api/generate/preview Gemini', error);
      return NextResponse.json({
        error: 'SCRIPT_PREVIEW_FAILED',
        message: error.message,
        requestId,
      }, { status: 422 });
    }

    logApiFailure(requestId, '/api/generate/preview POST', error);
    return NextResponse.json({
      error: 'SCRIPT_PREVIEW_UNAVAILABLE',
      message: 'Could not prepare this script preview. Your approved prompt is still here; try again.',
      requestId,
    }, { status: 503 });
  }

  try {
    await finalizeGeminiUsageEvent({
      workspaceId: access.context.workspace.id,
      eventId: usageEventId,
      status: 'succeeded',
      ...(plan.usage || { geminiInputTokens: null, geminiOutputTokens: null, geminiTokens: null, usageComplete: false }),
    });
  } catch (error) {
    logApiFailure(requestId, '/api/generate/preview usage finalization', error);
    return NextResponse.json({
      error: 'SCRIPT_PREVIEW_USAGE_UNAVAILABLE',
      message: 'The script was prepared, but its usage record is still pending. Please try again later.',
      requestId,
    }, { status: 503 });
  }

  try {
    const saved = await createWorkspacePlanPreview({
      workspaceId: access.context.workspace.id,
      userId: access.context.user.id,
      topic,
      generationPrompt,
      audience,
      tone,
      plan,
    });
    return NextResponse.json({
      previewId: saved.previewId,
      expiresAt: saved.expiresAt,
      topic,
      generationPrompt,
      audience,
      tone,
      preview: { title: plan.title, script: plan.script, scenes: plan.scenes, preflight: plan.preflight },
      requestId,
    }, { headers: { 'cache-control': 'private, no-store' } });
  } catch (error) {
    logApiFailure(requestId, '/api/generate/preview save', error);
    return NextResponse.json({
      error: 'SCRIPT_PREVIEW_UNAVAILABLE',
      message: 'Could not save this script preview. Your approved prompt is still here; try again.',
      requestId,
    }, { status: 503 });
  }
}
