<?php

/*
 | Client event allowlist = TRACKING_PLAN.md v1.
 | An event or prop that is not listed here is rejected / dropped by POST /api/events.
 |
 | Prop rules:
 |   string:N      text, cut to N characters
 |   query:N       search text: lower-case, emails/phone numbers removed, cut to N
 |   int:MIN:MAX   whole number, kept inside MIN..MAX
 |   bool          true / false
 |   uuid          UUID
 |   enum:a,b,c    one of the listed values
 */

return [
    'max_events'       => 50,          // per request
    'max_bytes'        => 64 * 1024,   // per request
    'max_skew_seconds' => 86400,       // browser clock further off than this → server time

    'events' => [
        'session_start' => [
            'versions' => [1],
            'required' => [],
            'props' => [
                'referrer_domain' => 'string:100',
                'utm_source'      => 'string:50',
                'utm_medium'      => 'string:50',
                'utm_campaign'    => 'string:50',
                'landing_page'    => 'string:200',
                'is_pwa'          => 'bool',
            ],
        ],
        'page_view' => [
            'versions' => [1],
            'required' => ['page_type'],
            'props' => [
                'page_type' => 'enum:home,video,category,search,watchlist,ai_studio,profile,pricing,other',
                'title'     => 'string:120',
            ],
        ],
        'search' => [
            'versions' => [1],
            'required' => ['search_id', 'query'],
            'props' => [
                'search_id'     => 'uuid',
                'query'         => 'query:100',
                'results_count' => 'int:0:100000',
            ],
        ],
        'search_click' => [
            'versions' => [1],
            'required' => ['search_id', 'video_id'],
            'props' => [
                'search_id' => 'uuid',
                'video_id'  => 'int:1:2000000000',
                'position'  => 'int:1:1000',
            ],
        ],
        'buffering' => [
            'versions' => [1],
            'required' => ['video_id', 'wait_ms'],
            'props' => [
                'video_id'     => 'int:1:2000000000',
                'play_id'      => 'uuid',
                'position_sec' => 'int:0:86400',
                'wait_ms'      => 'int:500:60000',
                'initial'      => 'bool',
            ],
        ],
        'video_share' => [
            'versions' => [1],
            'required' => ['video_id', 'channel'],
            'props' => [
                'video_id' => 'int:1:2000000000',
                'channel'  => 'enum:whatsapp,facebook,x,telegram,linkedin,copy_link,native',
            ],
        ],
    ],
];
