// Browser first: the session opens once to clear the challenge, then every
// page is fetched over HTTP from the cleared address. A refusal means the
// clearance expired, so it is renewed once before falling back to the page.
export function createLoader({ openSession, httpFetch }) {
    let session = null;

    async function load(offset) {
        if (!session) session = await openSession();

        try {
            return await httpFetch(session, offset);
        } catch (error) {
            if (!error.needsClearance) throw error;
            await session.refresh();
            try {
                return await httpFetch(session, offset);
            } catch (retryError) {
                if (!retryError.needsClearance) throw retryError;
                return session.fetchInPage(offset);
            }
        }
    }

    load.close = async () => {
        const active = session;
        session = null;
        await active?.close();
    };

    return load;
}
