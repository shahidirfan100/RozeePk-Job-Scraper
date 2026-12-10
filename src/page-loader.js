// Page loading starts on plain HTTP because it is fast when no challenge is
// up. Once every HTTP route is refused, the whole run moves to the browser, so
// later pages do not pay the solve again.
export function createPageLoader({ httpFetch, openBrowser }) {
    let source = null;

    async function load(offset) {
        if (source) return source.fetch(offset);

        try {
            return await httpFetch(offset);
        } catch (error) {
            if (error.permanent) throw error;
            source = await openBrowser(error);
            return source.fetch(offset);
        }
    }

    load.close = async () => {
        const active = source;
        source = null;
        await active?.close();
    };

    return load;
}
