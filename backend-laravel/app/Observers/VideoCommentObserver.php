<?php

namespace App\Observers;

use App\Models\VideoComment;
use App\Services\EventPublisher;

class VideoCommentObserver
{
    public function created(VideoComment $comment): void
    {
        app(EventPublisher::class)->publish('comment_created', [
            'user_id'  => $comment->user_id,
            'video_id' => $comment->video_id,
        ], [
            'comment_id'     => $comment->id,
            'comment_length' => mb_strlen((string) $comment->comment),
            'is_reply'       => $comment->parent_id !== null,
            'status'         => $comment->status ?? null,
        ]);
    }
}
