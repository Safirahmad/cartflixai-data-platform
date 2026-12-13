<?php

return [
    'enabled' => env('KAFKA_ENABLED', false),
    'brokers' => env('KAFKA_BROKERS', 'localhost:9092'),
    'fallback_file' => storage_path('logs/events-fallback.jsonl'),

    'topics' => [
        'video'      => 'cartflix.video_events',
        'engagement' => 'cartflix.engagement_events',
        'user'       => 'cartflix.user_events',
        'ai'         => 'cartflix.ai_events',
        'client'     => 'cartflix.client_events',
    ],

    'routing' => [
        'video_view' => 'video', 'video_play' => 'video', 'watch_progress' => 'video',
        'video_like' => 'engagement', 'video_unlike' => 'engagement',
        'watchlist_add' => 'engagement', 'watchlist_remove' => 'engagement',
        'comment_created' => 'engagement',
        'user_signup' => 'user', 'user_login' => 'user',
        'subscription_started' => 'user', 'subscription_changed' => 'user',
        'ai_generation_requested' => 'ai', 'ai_generation_status' => 'ai',
        // Browser events from POST /api/events (TRACKING_PLAN.md)
        'session_start' => 'client', 'page_view' => 'client',
        'search' => 'client', 'search_click' => 'client',
        'buffering' => 'client', 'video_share' => 'client',
        // Server events (later stages)
        'video_reported' => 'engagement', 'video_uploaded' => 'video',
    ],

    'progress_every_seconds' => 30,
];
