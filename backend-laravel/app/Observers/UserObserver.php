<?php

namespace App\Observers;

use App\Models\User;
use App\Services\EventPublisher;

// Naya user (email signup, Google, ya admin ne banaya)
class UserObserver
{
    public function created(User $user): void
    {
        $path = app()->runningInConsole() ? 'console' : request()->path();

        app(EventPublisher::class)->publish('user_signup', [
            'user_id' => $user->id,
        ], [
            'method' => str_contains($path, 'google') ? 'google' : (str_contains($path, 'signup') ? 'email' : 'admin'),
        ]);
    }
}
