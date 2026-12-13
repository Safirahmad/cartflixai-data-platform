<?php

namespace App\Observers;

use App\Models\UserSubscription;
use App\Services\EventPublisher;

class UserSubscriptionObserver
{
    public function created(UserSubscription $sub): void
    {
        app(EventPublisher::class)->publish('subscription_started', [
            'user_id' => $sub->user_id,
        ], $this->props($sub));
    }

    public function updated(UserSubscription $sub): void
    {
        if (!$sub->wasChanged(['status', 'plan_id', 'ends_at'])) {
            return;
        }
        app(EventPublisher::class)->publish('subscription_changed', [
            'user_id' => $sub->user_id,
        ], $this->props($sub) + ['old_status' => $sub->getOriginal('status')]);
    }

    protected function props(UserSubscription $sub): array
    {
        return [
            'subscription_id' => $sub->id,
            'plan_id'         => $sub->plan_id,
            'plan_name'       => $sub->plan_name,
            'level'           => $sub->level,
            'billing_cycle'   => $sub->billing_cycle,
            'amount'          => $sub->amount,
            'status'          => $sub->status,
            'source'          => $sub->source,
            'starts_at'       => optional($sub->starts_at)->toIso8601String(),
            'ends_at'         => optional($sub->ends_at)->toIso8601String(),
        ];
    }
}
