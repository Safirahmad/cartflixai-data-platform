<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Model;

class AnalyticsSnapshot extends Model
{
    protected $fillable = ['schema_version', 'generated_at', 'payload', 'payload_sha256'];

    protected $casts = ['generated_at' => 'datetime'];
}
