<?php
// Only the routes added for the data platform (excerpt of routes/api.php).

// Browser events -> Kafka (anonymous allowed, rate limited per IP)
Route::post('events', [\App\Http\Controllers\Api\EventIngestController::class, 'store'])
    ->middleware('throttle:120,1,client_events');

// Databricks nightly snapshot. No login: authenticated by HMAC-SHA256 signature.
Route::post('internal/analytics-snapshot', [\App\Http\Controllers\Api\AnalyticsIngestController::class, 'store'])
    ->middleware('throttle:6,60');

// Super-admin dashboard reads the latest snapshot
Route::middleware(['api.auth', 'api.admin:super'])->group(function () {
    Route::get('admin/analytics', [\App\Http\Controllers\Api\AnalyticsController::class, 'show']);
});
