<?php

namespace App\Observers;

use App\Models\Watchlist;
use App\Services\EventPublisher;

class WatchlistObserver
{
    public function created(Watchlist $row): void  { $this->send('watchlist_add', $row); }
    public function restored(Watchlist $row): void { $this->send('watchlist_add', $row); }
    public function deleted(Watchlist $row): void  { $this->send('watchlist_remove', $row); }

    protected function send(string $type, Watchlist $row): void
    {
        app(EventPublisher::class)->publish($type, [
            'user_id'  => $row->user_id,
            'video_id' => $row->video_id,
        ]);
    }
}
