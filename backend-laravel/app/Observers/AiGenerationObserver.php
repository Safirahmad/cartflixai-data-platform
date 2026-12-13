<?php

namespace App\Observers;

use App\Models\AiGeneration;
use App\Services\EventPublisher;

// AI video: the request and every status change (generating -> stitching -> saving -> done/failed)
class AiGenerationObserver
{
    public function created(AiGeneration $gen): void
    {
        app(EventPublisher::class)->publish('ai_generation_requested', [
            'user_id' => $gen->user_id,
        ], [
            'generation_id' => $gen->id,
            'prompt'        => mb_substr((string) $gen->prompt, 0, 300),
            'style'         => $gen->style,
            'length'        => $gen->length,
            'shape'         => $gen->shape,
            'status'        => $gen->status,
        ]);
    }

    public function updated(AiGeneration $gen): void
    {
        if (!$gen->wasChanged('status')) {
            return;
        }
        app(EventPublisher::class)->publish('ai_generation_status', [
            'user_id' => $gen->user_id,
        ], [
            'generation_id'   => $gen->id,
            'old_status'      => $gen->getOriginal('status'),
            'status'          => $gen->status,
            'error'           => $gen->error ? mb_substr((string) $gen->error, 0, 200) : null,
            'seconds_elapsed' => $gen->created_at ? now()->diffInSeconds($gen->created_at) : null,
        ]);
    }
}
