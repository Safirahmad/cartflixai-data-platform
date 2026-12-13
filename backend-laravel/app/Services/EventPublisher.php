<?php

namespace App\Services;

use Illuminate\Support\Facades\Log;
use Illuminate\Support\Str;

class EventPublisher
{
    /** @var \RdKafka\Producer|null */
    protected $producer = null;
    protected bool $producerFailed = false;
    protected bool $pending = false;

    /**
     * $meta (optional, used by /api/events): 'event_id' and 'anonymous_id' coming from the
     * browser tracker, so Databricks can remove duplicates and follow a guest across visits.
     */
    public function publish(string $eventType, array $data = [], array $properties = [], array $meta = []): void
    {
        try {
            $event = $this->buildEvent($eventType, $data, $properties, $meta);
            $payload = json_encode($event, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
            $topic = $this->topicFor($eventType);
            $key = (string) ($event['user_id'] ?? $event['anonymous_id'] ?? '');

            if ($this->kafkaReady()) {
                $this->producer->newTopic($topic)->produce(RD_KAFKA_PARTITION_UA, 0, $payload, $key ?: null);
                $this->producer->poll(0);
                $this->pending = true;
                return;
            }

            $this->fallback($topic, $payload);
        } catch (\Throwable $e) {
            Log::warning('[events] publish failed: ' . $e->getMessage(), ['event_type' => $eventType]);
        }
    }

    public function flush(int $timeoutMs = 2000): void
    {
        if (!$this->pending || !$this->producer) {
            return;
        }
        try {
            $result = $this->producer->flush($timeoutMs);
            if ($result !== RD_KAFKA_RESP_ERR_NO_ERROR) {
                Log::warning('[events] flush incomplete, some events may be lost', ['code' => $result]);
            }
        } catch (\Throwable $e) {
            Log::warning('[events] flush failed: ' . $e->getMessage());
        }
        $this->pending = false;
    }

    protected function buildEvent(string $eventType, array $data, array $properties, array $meta = []): array
    {
        $request = app()->runningInConsole() ? null : request();
        $user = $data['user_id'] ?? ($request && $request->authUser ? $request->authUser->id : null);
        $ip = $request ? $request->ip() : null;

        return [
            'event_id'       => $meta['event_id'] ?? (string) Str::uuid(),
            'event_type'     => $eventType,
            'event_time'     => now()->utc()->format('Y-m-d\TH:i:s.v\Z'),
            'user_id'        => $user !== null ? (int) $user : null,
            'anonymous_id'   => $user === null ? ($meta['anonymous_id'] ?? ($ip ? $this->hashIp($ip) : null)) : null,
            'video_id'       => isset($data['video_id']) ? (int) $data['video_id'] : null,
            'country'        => $request ? $this->country($request) : null,
            'platform'       => $request ? $this->platform($request) : 'server',
            'properties'     => (object) $properties,
            'schema_version' => 1,
        ];
    }

    protected function topicFor(string $eventType): string
    {
        $group = config("kafka.routing.$eventType", 'engagement');
        return config("kafka.topics.$group");
    }

    protected function kafkaReady(): bool
    {
        if ($this->producer) {
            return true;
        }
        if ($this->producerFailed || !config('kafka.enabled') || !extension_loaded('rdkafka')) {
            return false;
        }

        try {
            $conf = new \RdKafka\Conf();
            $conf->set('bootstrap.servers', config('kafka.brokers'));
            $conf->set('client.id', 'cartflix-laravel');
            $conf->set('acks', '1');
            $conf->set('linger.ms', '20');
            $conf->set('compression.codec', 'lz4');
            $conf->set('message.timeout.ms', '5000');
            $conf->set('socket.timeout.ms', '3000');
            $this->producer = new \RdKafka\Producer($conf);
            return true;
        } catch (\Throwable $e) {
            $this->producerFailed = true;
            Log::warning('[events] producer init failed: ' . $e->getMessage());
            return false;
        }
    }

    protected function fallback(string $topic, string $payload): void
    {
        @file_put_contents(
            config('kafka.fallback_file'),
            json_encode(['topic' => $topic, 'event' => json_decode($payload, true)]) . "\n",
            FILE_APPEND | LOCK_EX
        );
    }

    protected function hashIp(string $ip): string
    {
        return substr(hash_hmac('sha256', $ip, (string) config('app.key')), 0, 16);
    }

    protected function country($request): ?string
    {
        $c = strtoupper((string) $request->header('CF-IPCountry'));
        return (preg_match('/^[A-Z]{2}$/', $c) && !in_array($c, ['XX', 'T1'])) ? $c : null;
    }

    protected function platform($request): string
    {
        $explicit = strtolower((string) $request->header('X-Client-Platform'));
        if (in_array($explicit, ['android', 'ios', 'web', 'tv'], true)) {
            return $explicit;
        }
        $ua = (string) $request->userAgent();
        if (stripos($ua, 'Dart') !== false) return 'app';
        if (stripos($ua, 'Android') !== false) return 'android_web';
        if (preg_match('/iPhone|iPad/i', $ua)) return 'ios_web';
        if (stripos($ua, 'Mobi') !== false) return 'mobile_web';
        return 'desktop_web';
    }
}
