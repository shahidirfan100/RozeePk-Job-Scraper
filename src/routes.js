// Which proxy route a request uses. Split out so the route order can be tested
// without starting the Actor.

export function buildRoutePlan(proxyInput, isAtHome) {
    const plan = [];
    const customUrls = Array.isArray(proxyInput?.proxyUrls)
        ? proxyInput.proxyUrls.filter((url) => typeof url === 'string' && url.trim())
        : [];

    if (customUrls.length > 0) {
        plan.push({ label: 'custom proxy', config: { proxyUrls: customUrls } });
    }

    const useApifyProxy = proxyInput?.useApifyProxy === true || (isAtHome && proxyInput?.useApifyProxy !== false);

    if (useApifyProxy) {
        const groups = proxyInput?.apifyProxyGroups;
        const country = proxyInput?.apifyProxyCountry;
        if (groups?.length || country) {
            plan.push({
                label: 'requested Apify Proxy route',
                config: {
                    useApifyProxy: true,
                    ...(groups?.length ? { apifyProxyGroups: groups } : {}),
                    ...(country ? { apifyProxyCountry: country } : {}),
                },
            });
        }
        // Datacenter egress is challenged most often, so it is tried last.
        plan.push({
            label: 'residential proxy (Pakistan)',
            config: { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'], apifyProxyCountry: 'PK' },
        });
        plan.push({
            label: 'residential proxy (United States)',
            config: { useApifyProxy: true, apifyProxyGroups: ['RESIDENTIAL'], apifyProxyCountry: 'US' },
        });
        plan.push({ label: 'Apify Proxy (datacenter)', config: { useApifyProxy: true } });
    }

    if (plan.length === 0) plan.push({ label: 'direct connection', config: null });
    return plan;
}

export function routeForAttempt(plan, attempt) {
    return plan[attempt % plan.length];
}
