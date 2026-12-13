<?php

namespace App\Providers;

use App\Models\AiGeneration;
use App\Models\User;
use App\Models\UserSubscription;
use App\Models\VideoComment;
use App\Models\VideoLike;
use App\Models\VideoView;
use App\Models\Watchlist;
use App\Observers\AiGenerationObserver;
use App\Observers\UserObserver;
use App\Observers\UserSubscriptionObserver;
use App\Observers\VideoCommentObserver;
use App\Observers\VideoLikeObserver;
use App\Observers\VideoViewObserver;
use App\Observers\WatchlistObserver;
use App\Services\EventPublisher;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\ServiceProvider;

class EventPublisherServiceProvider extends ServiceProvider
{
    public function register()
    {
        // One publisher (one Kafka connection) per request
        $this->app->singleton(EventPublisher::class);
    }

    public function boot()
    {
        VideoView::observe(VideoViewObserver::class);
        VideoLike::observe(VideoLikeObserver::class);
        Watchlist::observe(WatchlistObserver::class);
        VideoComment::observe(VideoCommentObserver::class);
        User::observe(UserObserver::class);
        UserSubscription::observe(UserSubscriptionObserver::class);
        AiGeneration::observe(AiGenerationObserver::class);

        // Flush events to Kafka AFTER the response has gone to the user
        $this->app->terminating(function () {
            $this->app->make(EventPublisher::class)->flush();
        });

        // Queue workers (AI generation, video processing) never "terminate",
        // so also flush after every job
        Queue::after(function () {
            $this->app->make(EventPublisher::class)->flush();
        });
    }
}
