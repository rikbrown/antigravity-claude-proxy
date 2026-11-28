/**
 * Test Account Pinning - X-Antigravity-Account header (#425)
 *
 * Verifies:
 * 1. Header validation: API key gate, case-insensitive trim match, unknown/disabled/invalid errors
 * 2. Server-side error mapping: 400 / 401 / 403 / 429 + retry-after (ceil, min 1, 60 default),
 *    while un-pinned 429 / RESOURCE_EXHAUSTED keeps mapping to 400
 * 3. Non-streaming (sendMessage) and streaming (sendMessageStream) pinned execution:
 *    - uses only the named account (strategy selectAccount not called)
 *    - tracked rate limit rejects immediately with PinnedAccountRateLimitedError + retryAfterMs
 *    - Google 429 rejects immediately with PinnedAccountRateLimitedError, records rate-limit state,
 *      no account switch, no wait, no model fallback
 *    - unknown / disabled / invalid email rejects with PinnedAccountError
 *    - streaming pinned errors reject before headers via firstEvent
 *    - transient network errors still retry on the same pinned account
 *    - model capacity 429 still retries on the same pinned account
 */

const os = require('os');
const fs = require('fs');
const path = require('path');

// Isolate server import from any user config / accounts on disk
const tempHome = fs.mkdtempSync(path.join(os.tmpdir(), 'account-pin-test-'));
process.env.HOME = tempHome;
process.env.USERPROFILE = tempHome;
for (const key of ['HTTPS_PROXY', 'https_proxy', 'HTTP_PROXY', 'http_proxy', 'NO_PROXY', 'no_proxy']) {
    delete process.env[key];
}

async function runTests() {
    console.log('╔══════════════════════════════════════════════════════════════╗');
    console.log('║               ACCOUNT PINNING TEST SUITE (#425)              ║');
    console.log('╚══════════════════════════════════════════════════════════════╝\n');

    const { sendMessage } = await import('../src/cloudcode/message-handler.js');
    const { sendMessageStream } = await import('../src/cloudcode/streaming-handler.js');
    const { firstEvent } = await import('../src/utils/stream-response.js');
    const { PinnedAccountError, PinnedAccountRateLimitedError } = await import('../src/errors.js');
    const { resolvePinnedAccountHeader, toErrorResponse, parseError } = await import('../src/server.js');

    let passed = 0;
    let failed = 0;

    async function test(name, fn) {
        try {
            await fn();
            console.log(`✓ ${name}`);
            passed++;
        } catch (e) {
            console.log(`✗ ${name}`);
            console.log(`  Error: ${e.message}`);
            failed++;
        }
    }

    function assert(cond, msg) {
        if (!cond) throw new Error(msg || 'assertion failed');
    }

    function makeAccountManager(accounts) {
        const calls = [];
        return {
            calls,
            accounts,
            getAllAccounts: () => accounts,
            getAccountCount: () => accounts.length,
            clearExpiredLimits() {
                const now = Date.now();
                for (const acc of accounts) {
                    if (!acc.modelRateLimits) continue;
                    for (const limit of Object.values(acc.modelRateLimits)) {
                        if (limit.isRateLimited && limit.resetTime <= now) {
                            limit.isRateLimited = false;
                            limit.resetTime = null;
                        }
                    }
                }
            },
            getAvailableAccounts: () => {
                calls.push(['getAvailableAccounts']);
                return accounts.filter(a => a.enabled !== false && !a.isInvalid);
            },
            isAllAccountsInvalid: () => false,
            getInvalidAccounts: () => accounts.filter(a => a.isInvalid),
            isAllRateLimited: () => false,
            getMinWaitTimeMs: () => 0,
            selectAccount: () => {
                calls.push(['selectAccount']);
                return { account: accounts[0], waitMs: 0 };
            },
            getRateLimitInfo(email, modelId) {
                const acc = accounts.find(a => a.email === email);
                const limit = acc?.modelRateLimits?.[modelId];
                if (!limit) return { isRateLimited: false, actualResetMs: null, waitMs: 0 };
                const waitMs = limit.resetTime ? Math.max(0, limit.resetTime - Date.now()) : 0;
                return {
                    isRateLimited: Boolean(limit.isRateLimited && waitMs > 0),
                    actualResetMs: limit.actualResetMs || null,
                    waitMs
                };
            },
            getCooldownRemaining: () => 0,
            async getTokenForAccount(acc) {
                calls.push(['getTokenForAccount', acc.email]);
                return `token-${acc.email}`;
            },
            async getProjectForAccount(acc) {
                calls.push(['getProjectForAccount', acc.email]);
                return `project-${acc.email}`;
            },
            markRateLimited(email, resetMs, modelId) {
                calls.push(['markRateLimited', email, resetMs, modelId]);
                const acc = accounts.find(a => a.email === email);
                if (acc) {
                    acc.modelRateLimits = acc.modelRateLimits || {};
                    acc.modelRateLimits[modelId] = {
                        isRateLimited: true,
                        resetTime: Date.now() + (resetMs || 10000),
                        actualResetMs: resetMs || 10000
                    };
                }
            },
            markInvalid(email, reason) { calls.push(['markInvalid', email, reason]); },
            notifySuccess(acc, model) { calls.push(['notifySuccess', acc.email, model]); },
            notifyRateLimit(acc, model) { calls.push(['notifyRateLimit', acc.email, model]); },
            notifyFailure(acc, model) { calls.push(['notifyFailure', acc.email, model]); },
            getConsecutiveFailures: () => 0,
            incrementConsecutiveFailures(email) { calls.push(['incrementConsecutiveFailures', email]); return 1; },
            clearTokenCache() {},
            clearProjectCache() {}
        };
    }

    function fakeRes() {
        return {
            headersSent: false,
            statusCode: null,
            headers: {},
            chunks: [],
            ended: false,
            status(code) { this.statusCode = code; return this; },
            setHeader(k, v) { this.headers[k] = v; },
            flushHeaders() { this.headersSent = true; },
            write(chunk) { this.chunks.push(chunk); },
            end() { this.ended = true; }
        };
    }

    const request = {
        model: 'gemini-2.5-flash',
        max_tokens: 64,
        messages: [{ role: 'user', content: 'hi' }]
    };

    const okJsonResponse = () => new Response(JSON.stringify({
        response: {
            candidates: [{ content: { role: 'model', parts: [{ text: 'ok' }] }, finishReason: 'STOP' }],
            usageMetadata: { promptTokenCount: 1, candidatesTokenCount: 1 }
        }
    }), { status: 200, headers: { 'content-type': 'application/json' } });

    const okSseResponse = () => {
        const encoder = new TextEncoder();
        const stream = new ReadableStream({
            start(controller) {
                controller.enqueue(encoder.encode('data: {"response":{"candidates":[{"content":{"parts":[{"text":"hi"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1}}}\n\n'));
                controller.close();
            }
        });
        return new Response(stream, { status: 200, headers: { 'content-type': 'text/event-stream' } });
    };

    const realFetch = global.fetch;

    // ── Header & server-side mapping ──────────────────────────────────────

    await test('header ignored when no API key is configured (calls onIgnored)', () => {
        const am = makeAccountManager([{ email: 'a@example.com', enabled: true }]);
        let ignoredCount = 0;
        const result = resolvePinnedAccountHeader('nobody@example.com', am, {
            apiKeyConfigured: false,
            onIgnored: () => { ignoredCount++; }
        });
        assert(result === null, `expected null, got ${JSON.stringify(result)}`);
        assert(ignoredCount === 1, `expected onIgnored called once, got ${ignoredCount}`);
    });

    await test('header match is case-insensitive and trimmed', () => {
        const accB = { email: 'Alice@Example.com', enabled: true };
        const am = makeAccountManager([{ email: 'other@example.com', enabled: true }, accB]);
        const result = resolvePinnedAccountHeader('  alice@example.COM  ', am, { apiKeyConfigured: true });
        assert(result === accB, 'expected matching account object');
    });

    await test('unknown email throws 400 invalid_request_error', () => {
        const am = makeAccountManager([{ email: 'a@example.com', enabled: true }]);
        let err;
        try {
            resolvePinnedAccountHeader('missing@example.com', am, { apiKeyConfigured: true });
        } catch (e) {
            err = e;
        }
        assert(err instanceof PinnedAccountError, `expected PinnedAccountError, got ${err}`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 400, `status ${mapped.status}`);
        assert(mapped.body.type === 'error' && mapped.body.error.type === 'invalid_request_error', JSON.stringify(mapped.body));
        assert(Object.keys(mapped.headers).length === 0, JSON.stringify(mapped.headers));
    });

    await test('disabled account throws 403 permission_error', () => {
        const am = makeAccountManager([{ email: 'off@example.com', enabled: false }]);
        let err;
        try {
            resolvePinnedAccountHeader('off@example.com', am, { apiKeyConfigured: true });
        } catch (e) {
            err = e;
        }
        assert(err instanceof PinnedAccountError, `expected PinnedAccountError, got ${err}`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 403, `status ${mapped.status}`);
        assert(mapped.body.error.type === 'permission_error', JSON.stringify(mapped.body));
    });

    await test('invalid account throws 401 authentication_error', () => {
        const am = makeAccountManager([{ email: 'bad@example.com', enabled: true, isInvalid: true, invalidReason: 'Token revoked' }]);
        let err;
        try {
            resolvePinnedAccountHeader('bad@example.com', am, { apiKeyConfigured: true });
        } catch (e) {
            err = e;
        }
        assert(err instanceof PinnedAccountError, `expected PinnedAccountError, got ${err}`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 401, `status ${mapped.status}`);
        assert(mapped.body.error.type === 'authentication_error', JSON.stringify(mapped.body));
    });

    await test('server mapping: PinnedAccountRateLimitedError -> 429 + retry-after (ceil, min 1, 60 default)', () => {
        const r1 = toErrorResponse(new PinnedAccountRateLimitedError('limited', 1200, 'a@example.com'));
        assert(r1.status === 429, `status ${r1.status}`);
        assert(r1.headers['retry-after'] === '2', `retry-after ${r1.headers['retry-after']}`);
        assert(r1.body.type === 'error' && r1.body.error.type === 'rate_limit_error', JSON.stringify(r1.body));

        const rMin = toErrorResponse(new PinnedAccountRateLimitedError('limited', 150, 'a@example.com'));
        assert(rMin.headers['retry-after'] === '1', `min 1s, got ${rMin.headers['retry-after']}`);

        const rUnknown = toErrorResponse(new PinnedAccountRateLimitedError('limited', null, 'a@example.com'));
        assert(rUnknown.status === 429, `status ${rUnknown.status}`);
        assert(rUnknown.headers['retry-after'] === '60', `default 60s, got ${rUnknown.headers['retry-after']}`);
        assert(rUnknown.body.error.type === 'rate_limit_error', JSON.stringify(rUnknown.body));

        // Un-pinned 429 / RESOURCE_EXHAUSTED still maps to 400 invalid_request_error with no retry-after
        const unpinned = toErrorResponse(new Error('RESOURCE_EXHAUSTED: Rate limited on gemini-2.5-flash.'));
        assert(unpinned.status === 400, `unpinned status ${unpinned.status}`);
        assert(unpinned.body.error.type === 'invalid_request_error', JSON.stringify(unpinned.body));
        assert(!unpinned.headers['retry-after'], 'unpinned must not set retry-after');
        assert(parseError(new Error('429 RESOURCE_EXHAUSTED')).statusCode === 400, 'parseError keeps 400 for unpinned');
    });

    // ── Non-streaming sendMessage ─────────────────────────────────────────

    await test('sendMessage: pinned call uses only the named account and never calls selectAccount', async () => {
        const am = makeAccountManager([
            { email: 'first@example.com', enabled: true },
            { email: 'second@example.com', enabled: true }
        ]);
        global.fetch = async () => okJsonResponse();
        try {
            const res = await sendMessage(request, am, true, { account: 'SECOND@example.com ' });
            assert(res.content[0].text === 'ok', JSON.stringify(res));
        } finally {
            global.fetch = realFetch;
        }
        assert(!am.calls.some(([n]) => n === 'selectAccount'), 'selectAccount must not be called');
        const tokenCalls = am.calls.filter(([n]) => n === 'getTokenForAccount').map(([, email]) => email);
        assert(tokenCalls.length === 1 && tokenCalls[0] === 'second@example.com', `token calls: ${JSON.stringify(tokenCalls)}`);
    });

    await test('sendMessage: pinned + tracked rate limit rejects immediately with retryAfterMs, no wait, no fetch', async () => {
        const am = makeAccountManager([
            { email: 'free@example.com', enabled: true },
            {
                email: 'limited@example.com',
                enabled: true,
                modelRateLimits: {
                    [request.model]: { isRateLimited: true, resetTime: Date.now() + 25_000, actualResetMs: 25_000 }
                }
            }
        ]);
        let fetches = 0;
        global.fetch = async () => { fetches++; return okJsonResponse(); };
        const t0 = Date.now();
        let err;
        try {
            await sendMessage(request, am, true, { account: 'limited@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        const elapsed = Date.now() - t0;
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs > 20_000 && err.retryAfterMs <= 25_000, `retryAfterMs=${err.retryAfterMs}`);
        assert(elapsed < 500, `should not wait, took ${elapsed}ms`);
        assert(fetches === 0, `expected 0 fetches, got ${fetches}`);
        assert(!am.calls.some(([n]) => n === 'selectAccount'), 'selectAccount must not be called');
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && Number(mapped.headers['retry-after']) >= 21, JSON.stringify(mapped));
    });

    await test('sendMessage: Google 429 on pinned account records state and rejects with PinnedAccountRateLimitedError', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        let fetches = 0;
        global.fetch = async () => {
            fetches++;
            return new Response(
                JSON.stringify({ error: { code: 429, status: 'RESOURCE_EXHAUSTED', message: 'QUOTA_EXHAUSTED' } }),
                { status: 429, headers: { 'retry-after': '42' } }
            );
        };
        const t0 = Date.now();
        let err;
        try {
            await sendMessage(request, am, true, { account: 'pinned@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        const elapsed = Date.now() - t0;
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs === 42_000, `expected 42000ms, got ${err.retryAfterMs}`);
        assert(elapsed < 500, `must not sleep/wait, took ${elapsed}ms`);
        assert(fetches === 1, `expected 1 fetch (no account switch or fallback), got ${fetches}`);
        assert(am.calls.some(([n, email, , model]) => n === 'markRateLimited' && email === 'pinned@example.com' && model === request.model),
            `markRateLimited must be recorded: ${JSON.stringify(am.calls)}`);
        assert(!am.calls.some(([n, email]) => n === 'getTokenForAccount' && email === 'other@example.com'), 'must not touch other account');
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && mapped.headers['retry-after'] === '42', JSON.stringify(mapped));
    });

    await test('sendMessage: Google 429 with no reset time sets retryAfterMs=null (-> retry-after: 60)', async () => {
        const am = makeAccountManager([{ email: 'pinned@example.com', enabled: true }]);
        global.fetch = async () => new Response(
            JSON.stringify({ error: { code: 429, status: 'RESOURCE_EXHAUSTED', message: 'Quota exhausted' } }),
            { status: 429 }
        );
        let err;
        try {
            await sendMessage(request, am, false, { account: 'pinned@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs === null, `expected null retryAfterMs, got ${err.retryAfterMs}`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && mapped.headers['retry-after'] === '60', JSON.stringify(mapped));
    });

    await test('sendMessage: unknown email rejects with 400 PinnedAccountError and no fetch', async () => {
        const am = makeAccountManager([{ email: 'a@example.com', enabled: true }]);
        let fetches = 0;
        global.fetch = async () => { fetches++; return okJsonResponse(); };
        let err;
        try {
            await sendMessage(request, am, false, { account: 'nope@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountError && err.statusCode === 400, `got ${err}`);
        assert(fetches === 0, `expected 0 fetches, got ${fetches}`);
        assert(!am.calls.some(([n]) => n === 'selectAccount'), 'selectAccount must not be called');
    });

    await test('sendMessage: transient network error still retries on the same pinned account', async () => {
        const am = makeAccountManager([
            { email: 'first@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        let fetches = 0;
        global.fetch = async () => {
            fetches++;
            if (fetches === 1) {
                const cause = Object.assign(new Error('timeout'), { code: 'UND_ERR_CONNECT_TIMEOUT' });
                throw new TypeError('fetch failed', { cause });
            }
            return okJsonResponse();
        };
        try {
            const res = await sendMessage(request, am, false, { account: 'pinned@example.com' });
            assert(res.content[0].text === 'ok', JSON.stringify(res));
        } finally {
            global.fetch = realFetch;
        }
        assert(fetches === 2, `expected 2 fetches (retry on same account), got ${fetches}`);
        assert(!am.calls.some(([n]) => n === 'selectAccount'), 'selectAccount must not be called');
        const tokenEmails = am.calls.filter(([n]) => n === 'getTokenForAccount').map(([, e]) => e);
        assert(tokenEmails.every(e => e === 'pinned@example.com'), `unexpected accounts: ${JSON.stringify(tokenEmails)}`);
    });

    // ── Streaming sendMessageStream ───────────────────────────────────────

    await test('sendMessageStream: pinned call uses only the named account and never calls selectAccount', async () => {
        const am = makeAccountManager([
            { email: 'first@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        global.fetch = async () => okSseResponse();
        const events = [];
        try {
            for await (const ev of sendMessageStream(request, am, true, { account: 'pinned@example.com' })) {
                events.push(ev.type);
            }
        } finally {
            global.fetch = realFetch;
        }
        assert(events.includes('message_start') && events.includes('message_stop'), JSON.stringify(events));
        assert(!am.calls.some(([n]) => n === 'selectAccount'), 'selectAccount must not be called');
        const tokenEmails = am.calls.filter(([n]) => n === 'getTokenForAccount').map(([, e]) => e);
        assert(tokenEmails.length === 1 && tokenEmails[0] === 'pinned@example.com', JSON.stringify(tokenEmails));
    });

    await test('sendMessageStream: tracked rate limit rejects before headers via firstEvent with 429 + retry-after', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            {
                email: 'limited@example.com',
                enabled: true,
                modelRateLimits: {
                    [request.model]: { isRateLimited: true, resetTime: Date.now() + 12_300, actualResetMs: 12_300 }
                }
            }
        ]);
        const res = fakeRes();
        let fetches = 0;
        global.fetch = async () => { fetches++; return okSseResponse(); };
        let err;
        try {
            const gen = sendMessageStream(request, am, true, { account: 'limited@example.com' });
            await firstEvent(res, gen, { graceMs: 200, pingMs: 50 });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(!res.headersSent, 'headers must not be sent yet so client gets real 429 status');
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(fetches === 0, `expected 0 fetches, got ${fetches}`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && mapped.body.error.type === 'rate_limit_error', JSON.stringify(mapped));
        assert(Number(mapped.headers['retry-after']) >= 12 && Number(mapped.headers['retry-after']) <= 13, JSON.stringify(mapped.headers));
    });

    await test('sendMessageStream: Google 429 rejects before headers, records rate limit, no switch or fallback', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        const res = fakeRes();
        let fetches = 0;
        global.fetch = async () => {
            fetches++;
            return new Response(
                JSON.stringify({
                    error: {
                        code: 429,
                        status: 'RESOURCE_EXHAUSTED',
                        message: 'Quota exhausted',
                        details: [{ metadata: { quotaResetDelay: '18.2s' } }]
                    }
                }),
                { status: 429 }
            );
        };
        let err;
        try {
            const gen = sendMessageStream(request, am, true, { account: 'pinned@example.com' });
            await firstEvent(res, gen, { graceMs: 200, pingMs: 50 });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(!res.headersSent, 'headers must not be sent');
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs === 18_200, `expected 18200ms, got ${err.retryAfterMs}`);
        assert(fetches === 1, `expected 1 fetch, got ${fetches}`);
        assert(am.calls.some(([n, email]) => n === 'markRateLimited' && email === 'pinned@example.com'), 'rate limit must be recorded');
        assert(!am.calls.some(([n]) => n === 'selectAccount'), 'selectAccount must not be called');
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && mapped.headers['retry-after'] === '19', JSON.stringify(mapped));
    });

    await test('sendMessageStream: model-capacity 429 keeps retry-on-same-account handling', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        let fetches = 0;
        global.fetch = async () => {
            fetches++;
            if (fetches === 1) {
                return new Response(
                    JSON.stringify({
                        error: {
                            code: 429,
                            status: 'RESOURCE_EXHAUSTED',
                            message: 'MODEL_CAPACITY_EXHAUSTED',
                            details: [{ metadata: { quotaResetDelay: '10ms' } }]
                        }
                    }),
                    { status: 429 }
                );
            }
            return okSseResponse();
        };
        const events = [];
        try {
            for await (const ev of sendMessageStream(request, am, false, { account: 'pinned@example.com' })) {
                events.push(ev.type);
            }
        } finally {
            global.fetch = realFetch;
        }
        assert(fetches === 2, `expected 2 fetches (capacity retry on same account), got ${fetches}`);
        assert(events.includes('message_stop'), `expected successful stream, got ${JSON.stringify(events)}`);
        assert(!am.calls.some(([n]) => n === 'selectAccount'), 'selectAccount must not be called');
    });

    console.log(`\n${passed} passed, ${failed} failed`);
    fs.rmSync(tempHome, { recursive: true, force: true });
    process.exit(failed > 0 ? 1 : 0);
}

runTests().catch((e) => {
    console.error(e);
    fs.rmSync(tempHome, { recursive: true, force: true });
    process.exit(1);
});
