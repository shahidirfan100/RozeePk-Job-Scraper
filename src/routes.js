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
        // Pakistan first: it is the pool that has cleared every challenge today,
        // and the global pool failed twice (a connection error, then a 120 s
        // timeout) before Pakistan cleared. The global pool stays behind it as
        // a second source of fresh addresses.
        const defaults = [
            [
                'residential proxy (Pakistan)',
                { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'], apifyProxyCountry: 'PK' },
            ],
            ['residential proxy (any country)', { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'] }],
            [
                'residential proxy (United States)',
                { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'], apifyProxyCountry: 'US' },
            ],
            // Datacenter egress is challenged most often, so it is tried last.
            ['Apify Proxy (datacenter)', { useApifyProxy: true }],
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
