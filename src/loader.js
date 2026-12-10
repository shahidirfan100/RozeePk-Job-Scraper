// Browser first: the session opens once to clear the challenge, then every
// page is fetched over HTTP from the cleared address. A refusal means the
// clearance expired, so it is renewed once; if the address cannot be cleared
// again it is spent, and a fresh session is opened instead.
export function createLoader({ openSession, httpFetch }) {
    let session = null;

    async function reopen(offset) {
        await session.close().catch(() => {});
        session = await openSession();
        try {
            return await httpFetch(session, offset);
        } catch (error) {
            if (!error.needsClearance) throw error;
            return session.fetchInPage(offset);
        }
    }

    async function load(offset) {
        if (!session) session = await openSession();

        try {
            return await httpFetch(session, offset);
        } catch (error) {
            if (!error.needsClearance) throw error;
        }

        try {
            await session.refresh();
        } catch {
            return reopen(offset);
        }

        try {
            return await httpFetch(session, offset);
        } catch (error) {
            if (!error.needsClearance) throw error;
        }

        return reopen(offset);
    }

    load.close = async () => {
        const active = session;
        session = null;
        await active?.close();
    };

    return load;
}
