<?php

return [
    // Shared secret: Databricks signs every snapshot with this (HMAC-SHA256)
    'ingest_secret'  => env('ANALYTICS_INGEST_SECRET'),
    // Biggest snapshot we accept (bytes)
    'max_bytes'      => 5 * 1024 * 1024,
    // Request must be signed within this many seconds of now
    'max_clock_skew' => 300,
    // How many snapshots to keep
    'keep'           => 7,
];
