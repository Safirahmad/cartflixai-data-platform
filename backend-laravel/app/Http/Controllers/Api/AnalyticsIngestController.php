<?php

namespace App\Http\Controllers\Api;

use App\Http\Controllers\Controller;
use App\Models\AnalyticsSnapshot;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\Cache;

/**
 * Databricks sends the nightly analytics snapshot here.
 * No login: the request must carry a valid HMAC signature instead.
 */
class AnalyticsIngestController extends Controller
{
    public function store(Request $request)
    {
        $secret = config('analytics.ingest_secret');
        if (!$secret) {
            return response()->json(['message' => 'Ingest disabled'], 503);
        }

        $body = $request->getContent();
        if ($body === '' || strlen($body) > config('analytics.max_bytes')) {
            return response()->json(['message' => 'Empty or too large'], 413);
        }

        // 1) Fresh request only (stops old requests being re-sent)
        $ts = (string) $request->header('X-Cartflix-Timestamp', '');
        if (!ctype_digit($ts) || abs(time() - (int) $ts) > config('analytics.max_clock_skew')) {
            return response()->json(['message' => 'Stale or missing timestamp'], 401);
        }

        // 2) Signature must match: HMAC-SHA256 of "timestamp.body"
        $sig = strtolower((string) $request->header('X-Cartflix-Signature', ''));
        $expected = hash_hmac('sha256', $ts . '.' . $body, $secret);
        if (!hash_equals($expected, $sig)) {
            return response()->json(['message' => 'Bad signature'], 401);
        }

        // 3) The exact same signed request is accepted only once
        if (!Cache::add('analytics:sig:' . $sig, 1, 600)) {
            return response()->json(['message' => 'Already received'], 409);
        }

        // 4) Basic shape check
        $data = json_decode($body, true);
        if (!is_array($data) || !isset($data['schema_version'], $data['generated_at'], $data['tabs'])
            || !is_array($data['tabs'])) {
            return response()->json(['message' => 'Missing schema_version, generated_at or tabs'], 422);
        }
        $generated = strtotime((string) $data['generated_at']);
        if ($generated === false) {
            return response()->json(['message' => 'Bad generated_at'], 422);
        }

        $snapshot = AnalyticsSnapshot::create([
            'schema_version' => substr((string) $data['schema_version'], 0, 10),
            'generated_at'   => date('Y-m-d H:i:s', $generated),
            'payload'        => $body,
            'payload_sha256' => hash('sha256', $body),
        ]);

        // Keep only the newest N snapshots
        $old = AnalyticsSnapshot::orderByDesc('id')->skip(config('analytics.keep'))->take(1000)->pluck('id');
        if ($old->isNotEmpty()) {
            AnalyticsSnapshot::whereIn('id', $old)->delete();
        }

        Cache::forget('analytics:latest');

        return response()->json(['ok' => true, 'id' => $snapshot->id], 201);
    }
}
