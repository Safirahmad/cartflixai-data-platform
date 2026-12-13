<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

class CreateAnalyticsSnapshotsTable extends Migration
{
    public function up()
    {
        Schema::create('analytics_snapshots', function (Blueprint $table) {
            $table->id();
            $table->string('schema_version', 10);
            $table->timestamp('generated_at')->nullable();
            $table->longText('payload');
            $table->char('payload_sha256', 64);
            $table->timestamps();
        });
    }

    public function down()
    {
        Schema::dropIfExists('analytics_snapshots');
    }
}
