<?php

namespace App\Http\Controllers\Api;

use App\Http\Controllers\Controller;
use App\Models\User;
use App\Services\EventPublisher;
use Illuminate\Http\Request;

/**
 * POST /api/events  (TRACKING_PLAN.md)
 * Browser events → checked against config/tracking.php → Kafka (cartflix.client_events).
 * Login is optional: guests send events too. user_id, country and device are filled
 * here from the token / headers, never taken from the browser.
 */
class EventIngestController extends Controller
{
    private const UUID = '/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i';

    public function store(Request $request, EventPublisher $publisher)
    {
        $body = $request->getContent();   // works for fetch (JSON) and sendBeacon (text/plain)
        if ($body === '' || strlen($body) > config('tracking.max_bytes')) {
            return response()->json(['message' => 'Empty or too large'], 413);
        }

        $data = json_decode($body, true);
        $events = is_array($data) ? ($data['events'] ?? null) : null;
        if (!is_array($events) || !array_is_list($events) || count($events) === 0) {
            return response()->json(['message' => 'Body must be {"events": [ ... ]}'], 422);
        }
        if (count($events) > config('tracking.max_events')) {
            return response()->json(['message' => 'Too many events in one request'], 422);
        }

        $this->attachUser($request);

        $accepted = 0;
        $errors = [];
        foreach ($events as $i => $raw) {
            $e = is_array($raw) ? $this->clean($raw) : 'not_an_object';
            if (is_string($e)) {
                $errors[] = ['index' => $i, 'reason' => $e];
                continue;
            }

            $props = $e['props'] + [
                'session_id' => $e['session_id'],
                'anon_id'    => $e['anonymous_id'],
                'page'       => $e['page'],
                'client_ts'  => $e['ts'],
                'v'          => $e['v'],
                'app_version'=> substr((string) $request->header('X-App-Version', ''), 0, 20) ?: null,
            ];

            $publisher->publish(
                $e['event'],
                ['video_id' => $e['props']['video_id'] ?? null],
                array_filter($props, fn ($v) => $v !== null),
                ['event_id' => $e['event_id'], 'anonymous_id' => $e['anonymous_id']]
            );
            $accepted++;
        }

        return response()->json([
            'accepted' => $accepted,
            'rejected' => count($errors),
            'errors'   => array_slice($errors, 0, 10),
        ], 202);
    }

    /** Same token check as ApiAuth, but a guest is fine (no 401). */
    private function attachUser(Request $request): void
    {
        if (!preg_match('/Bearer\s(\S+)/', (string) $request->header('Authorization'), $m)) {
            return;
        }
        $user = User::where('api_token', $m[1])->where('status', 'Active')->first();
        if ($user) {
            $request->merge(['authUser' => $user]);
        }
    }

    /** @return array|string  clean event, or the reason it was rejected */
    private function clean(array $e)
    {
        $name = $e['event'] ?? null;
        $def = is_string($name) ? config("tracking.events.$name") : null;
        if (!$def) {
            return 'unknown_event';
        }
        if (!$this->isUuid($e['event_id'] ?? null)) {
            return 'bad_event_id';
        }
        $v = filter_var($e['v'] ?? 1, FILTER_VALIDATE_INT);
        if ($v === false || !in_array($v, $def['versions'], true)) {
            return 'bad_version';
        }
        if (!$this->isUuid($e['anonymous_id'] ?? null) || !$this->isUuid($e['session_id'] ?? null)) {
            return 'bad_anonymous_or_session_id';
        }

        // page: path only, no query string
        $page = is_string($e['page'] ?? null) ? $e['page'] : '/';
        $page = substr(strtok($page, '?#') ?: '/', 0, 200);
        if ($page[0] !== '/') {
            $page = '/';
        }

        // browser time: keep if sane, else server time
        $ts = is_string($e['ts'] ?? null) ? strtotime($e['ts']) : false;
        if ($ts === false || abs(time() - $ts) > config('tracking.max_skew_seconds')) {
            $ts = time();
        }

        $in = is_array($e['props'] ?? null) ? $e['props'] : [];
        $props = [];
        foreach ($def['props'] as $key => $rule) {
            if (!array_key_exists($key, $in) || $in[$key] === null) {
                continue;
            }
            [$ok, $val] = $this->cast($in[$key], $rule);
            if (!$ok) {
                return "bad_prop:$key";
            }
            $props[$key] = $val;
        }
        foreach ($def['required'] as $key) {
            if (!array_key_exists($key, $props) || $props[$key] === '') {
                return "missing_prop:$key";
            }
        }

        return [
            'event'        => $name,
            'event_id'     => strtolower($e['event_id']),
            'v'            => $v,
            'anonymous_id' => strtolower($e['anonymous_id']),
            'session_id'   => strtolower($e['session_id']),
            'page'         => $page,
            'ts'           => gmdate('Y-m-d\TH:i:s\Z', $ts),
            'props'        => $props,
        ];
    }

    /** @return array{0: bool, 1: mixed} */
    private function cast($value, string $rule): array
    {
        $parts = explode(':', $rule);
        switch ($parts[0]) {
            case 'string':
                if (!is_scalar($value)) return [false, null];
                return [true, mb_substr(trim((string) $value), 0, (int) $parts[1])];

            case 'query':
                if (!is_scalar($value)) return [false, null];
                $q = mb_strtolower(trim((string) $value));
                $q = preg_replace('/\S+@\S+\.\S+/', '', $q);          // emails
                $q = preg_replace('/\+?\d[\d\s\-]{7,}\d/', '', $q);     // phone numbers
                $q = trim(preg_replace('/\s+/', ' ', $q));
                return [true, mb_substr($q, 0, (int) $parts[1])];

            case 'int':
                if (!is_numeric($value)) return [false, null];
                return [true, max((int) $parts[1], min((int) $parts[2], (int) round((float) $value)))];

            case 'bool':
                $b = filter_var($value, FILTER_VALIDATE_BOOLEAN, FILTER_NULL_ON_FAILURE);
                return $b === null ? [false, null] : [true, $b];

            case 'uuid':
                return $this->isUuid($value) ? [true, strtolower($value)] : [false, null];

            case 'enum':
                $allowed = explode(',', $parts[1]);
                return in_array($value, $allowed, true) ? [true, $value] : [false, null];
        }
        return [false, null];
    }

    private function isUuid($v): bool
    {
        return is_string($v) && preg_match(self::UUID, $v) === 1;
    }
}
