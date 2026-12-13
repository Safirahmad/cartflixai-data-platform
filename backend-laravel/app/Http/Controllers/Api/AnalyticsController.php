<?php

namespace App\Http\Controllers\Api;

use App\Http\Controllers\Controller;
use App\Models\AnalyticsSnapshot;
use Illuminate\Support\Facades\Cache;

/**
 * Admin panel reads the latest analytics snapshot from here.
 * Only reads our own small table: no heavy queries, no Databricks call.
 */
class AnalyticsController extends Controller
{
    public function show()
    {
        $latest = Cache::remember('analytics:latest', 3600, function () {
            $s = AnalyticsSnapshot::orderByDesc('id')->first();
            if (!$s) {
                return null;
            }
            return [
                'generated_at' => optional($s->generated_at)->toIso8601String(),
                'received_at'  => $s->created_at->toIso8601String(),
                'data'         => json_decode($s->payload, true),
            ];
        });

        if (!$latest) {
            return response()->json(['message' => 'No analytics data yet'], 404);
        }

        return response()->json($latest);
    }
}
