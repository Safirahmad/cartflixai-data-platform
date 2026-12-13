<?php

namespace App\Observers;

use App\Models\VideoView;
use App\Services\EventPublisher;

// new row in video_views = video_view event
class VideoViewObserver
{
    public function created(VideoView $view): void
    {
        app(EventPublisher::class)->publish('video_view', [
            'user_id'  => $view->user_id,
            'video_id' => $view->video_id,
        ]);
    }
}
