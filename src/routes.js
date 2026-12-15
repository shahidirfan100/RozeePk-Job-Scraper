// Which proxy route a request uses. Split out so the route order can be tested
// without starting the Actor.

// Two routes with the same egress config are the same pool, so they collapse.
function routeKey(config) {
    if (!config) return 'direct';
    return [
        config.useApifyProxy ?? false,
        (config.apifyProxyGroups ?? []).join(','),
        config.apifyProxyCountry ?? '',
        (config.proxyUrls ?? []).join(','),
    ].join('|');
}

export function buildRoutePlan(proxyInput, isAtHome) {
    const plan = [];
    const add = (label, config) => {
        if (plan.some((route) => routeKey(route.config) === routeKey(config))) return;
        plan.push({ label, config });
    };

    const customUrls = Array.isArray(proxyInput?.proxyUrls)
        ? proxyInput.proxyUrls.filter((url) => typeof url === 'string' && url.trim())
        : [];

    if (customUrls.length > 0) {
        add('custom proxy', { proxyUrls: customUrls });
    }

    const useApifyProxy = proxyInput?.useApifyProxy === true || (isAtHome && proxyInput?.useApifyProxy !== false);

    if (useApifyProxy) {
        // On 2026-12-15 residential Pakistan failed every cloud attempt (0 of 4
        // runs) while datacenter and residential US each cleared twice in 16-19 s,
        // so those two go first. An explicit country/group request still moves
        // that pool to the front.
        const defaults = [
            ['Apify Proxy (datacenter)', { useApifyProxy: true }],
            [
                'residential proxy (United States)',
                { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'], apifyProxyCountry: 'US' },
            ],
            [
                'residential proxy (Pakistan)',
                { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'], apifyProxyCountry: 'PK' },
            ],
            ['residential proxy (any country)', { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'] }],
        ];

        const groups = proxyInput?.apifyProxyGroups;
        const country = proxyInput?.apifyProxyCountry;
        let requestedConfig = null;
        if (groups?.length || country) {
            requestedConfig = { useApifyProxy: true };
            if (groups?.length) requestedConfig.apifyProxyGroups = groups;
            if (country) requestedConfig.apifyProxyCountry = country;
        }

        // A request for one of the default pools moves that pool to the front;
        // a request for any other pool is tried before them.
        const requestedIndex = requestedConfig
            ? defaults.findIndex(([, config]) => routeKey(config) === routeKey(requestedConfig))
            : -1;
        if (requestedConfig && requestedIndex === -1) add('requested Apify Proxy route', requestedConfig);

        let ordered = defaults;
        if (requestedIndex > 0) {
            ordered = [defaults[requestedIndex], ...defaults.filter((_, index) => index !== requestedIndex)];
        }
        for (const [label, config] of ordered) add(label, config);
    }

    if (plan.length === 0) plan.push({ label: 'direct connection', config: null });
    return plan;
}

export function routeForAttempt(plan, attempt) {
    return plan[attempt % plan.length];
}
