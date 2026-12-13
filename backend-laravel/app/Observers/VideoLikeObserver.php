<?php

namespace App\Observers;

use App\Models\VideoLike;
use App\Services\EventPublisher;

// Both like (create/restore) and unlike (soft delete) are recorded
class VideoLikeObserver
{
    public function created(VideoLike $like): void  { $this->send('video_like', $like); }
    public function restored(VideoLike $like): void { $this->send('video_like', $like); }
    public function deleted(VideoLike $like): void  { $this->send('video_unlike', $like); }

    protected function send(string $type, VideoLike $like): void
    {
        app(EventPublisher::class)->publish($type, [
            'user_id'  => $like->user_id,
            'video_id' => $like->video_id,
        ]);
    }
}
