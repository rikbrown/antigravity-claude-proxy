/**
 * Test Account Pinning - X-Antigravity-Account header (#425)
 *
 * Verifies:
 * 1. Header validation: API key gate, case-insensitive trim match, unknown/disabled/invalid errors
 * 2. Server-side error mapping: 400 / 401 / 403 / 429 + retry-after (ceil, min 1, 60 default),
 *    while un-pinned 429 / RESOURCE_EXHAUSTED keeps mapping to 400
 * 3. Non-streaming (sendMessage) and streaming (sendMessageStream) pinned execution using real
 *    rate-limits.js tracking:
 *    - uses only the named account (strategy selectAccount not called)
 *    - tracked rate limit / cooldown rejects immediately with PinnedAccountRateLimitedError + retryAfterMs
 *    - Google 429 rejects immediately with PinnedAccountRateLimitedError, records rate-limit state,
 *      retryAfterMs matches recorded backoff when Google omits reset time, no switch/wait/fallback
 *    - capacity retries running out (429 and 503/529) -> 429 PinnedAccountRateLimitedError matching recorded backoff
 *    - 403 VALIDATION_REQUIRED / ToS ban -> 401 PinnedAccountError (consistent with subsequent request)
 *    - all-endpoint transient 401 -> 401 PinnedAccountError (not 500 Max retries exceeded)
 *    - streaming empty-response refetch transient 401 retries once with fresh token -> succeeds (or 401 if still 401)
 *    - non-capacity 5xx -> throws without switching to another account
 *    - transient network errors still retry on the same pinned account
 * 4. Route-level tests against the real Express app from src/server.js (listening on port 0)
 */

const os = require('os');
const fs = require('fs');
const path = require('path');
const http = require('http');

// Isolate server & config imports from any user config / accounts on disk
const tempHome = fs.mkdtempSync(path.join(os.tmpdir(), 'account-pin-test-'));
process.env.HOME = tempHome;
process.env.USERPROFILE = tempHome;
process.env.API_KEY = 'test-pin-secret';
for (const key of ['HTTPS_PROXY', 'https_proxy', 'HTTP_PROXY', 'http_proxy', 'NO_PROXY', 'no_proxy']) {
    delete process.env[key];
}

// Seed isolated config and accounts before importing src/ modules
const configDir = path.join(tempHome, '.config', 'antigravity-proxy');
fs.mkdirSync(configDir, { recursive: true });
fs.writeFileSync(
    path.join(configDir, 'config.json'),
    JSON.stringify({
        apiKey: 'test-pin-secret',
        modelCatalogRefreshMs: 0,
        capacityBackoffTiersMs: [1, 1, 1, 1, 1],
        maxCapacityRetries: 2
    }, null, 2)
);
fs.writeFileSync(
    path.join(configDir, 'accounts.json'),
    JSON.stringify({
        accounts: [
            {
                email: 'alpha@example.com',
                source: 'manual',
                apiKey: 'token-alpha',
                projectId: 'proj-alpha',
                enabled: true,
                subscription: { tier: 'pro', projectId: 'proj-alpha' },
                quota: {
                    models: { 'gemini-2.5-flash': { remainingFraction: 1 } },
                    lastChecked: new Date().toISOString()
                }
            },
            {
                email: 'beta@example.com',
                source: 'manual',
                apiKey: 'token-beta',
                projectId: 'proj-beta',
                enabled: true,
                subscription: { tier: 'pro', projectId: 'proj-beta' },
                quota: {
                    models: { 'gemini-2.5-flash': { remainingFraction: 1 } },
                    lastChecked: new Date().toISOString()
                }
            }
        ],
        settings: {},
        activeIndex: 0
    }, null, 2)
);

function httpPostJson(port, urlPath, headers, bodyObj) {
    return new Promise((resolve, reject) => {
        const payload = JSON.stringify(bodyObj);
        const req = http.request({
            hostname: '127.0.0.1',
            port,
            path: urlPath,
            method: 'POST',
            headers: {
                'content-type': 'application/json',
                'content-length': Buffer.byteLength(payload),
                ...headers
            }
        }, (res) => {
            const chunks = [];
            res.on('data', (c) => chunks.push(c));
            res.on('end', () => {
                const raw = Buffer.concat(chunks).toString('utf8');
                let json = null;
                try { json = JSON.parse(raw); } catch { /* non-JSON body */ }
                resolve({ status: res.statusCode, headers: res.headers, raw, json });
            });
        });
        req.on('error', reject);
        req.write(payload);
        req.end();
    });
}

async function runTests() {
    console.log('╔══════════════════════════════════════════════════════════════╗');
    console.log('║               ACCOUNT PINNING TEST SUITE (#425)              ║');
    console.log('╚══════════════════════════════════════════════════════════════╝\n');

    const { sendMessage } = await import('../src/cloudcode/message-handler.js');
    const { sendMessageStream } = await import('../src/cloudcode/streaming-handler.js');
    const { firstEvent } = await import('../src/utils/stream-response.js');
    const { PinnedAccountError, PinnedAccountRateLimitedError } = await import('../src/errors.js');
    const { BACKOFF_BY_ERROR_TYPE, QUOTA_EXHAUSTED_BACKOFF_TIERS_MS } = await import('../src/constants.js');
    const rateLimits = await import('../src/account-manager/rate-limits.js');
    const serverModule = await import('../src/server.js');
    const {
        default: app,
        accountManager: serverAccountManager,
        resolvePinnedAccountHeader,
        toErrorResponse,
        parseError
    } = serverModule;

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

    // Account manager test double backed by the real rate-limits.js functions (no disk writes)
    function makeAccountManager(accounts, { tokenFor = null } = {}) {
        const calls = [];
        return {
            calls,
            accounts,
            getAllAccounts: () => accounts,
            getAccountCount: () => accounts.length,
            clearExpiredLimits: () => rateLimits.clearExpiredLimits(accounts),
            resetAllRateLimits() {
                calls.push(['resetAllRateLimits']);
                rateLimits.resetAllRateLimits(accounts);
            },
            getAvailableAccounts: (modelId) => {
                calls.push(['getAvailableAccounts', modelId]);
                return rateLimits.getAvailableAccounts(accounts, modelId);
            },
            isAllAccountsInvalid: () => {
                const enabled = accounts.filter(a => a.enabled !== false);
                return enabled.length > 0 && enabled.every(a => a.isInvalid);
            },
            getInvalidAccounts: () => rateLimits.getInvalidAccounts(accounts),
            isAllRateLimited: (modelId) => rateLimits.isAllRateLimited(accounts, modelId),
            getMinWaitTimeMs: (modelId) => rateLimits.getMinWaitTimeMs(accounts, modelId),
            selectAccount: () => {
                calls.push(['selectAccount']);
                return { account: accounts[0], waitMs: 0 };
            },
            getRateLimitInfo: (email, modelId) => rateLimits.getRateLimitInfo(accounts, email, modelId),
            getCooldownRemaining: (email) => {
                const acc = accounts.find(a => a.email === email);
                return acc ? rateLimits.getCooldownRemaining(acc) : 0;
            },
            markAccountCoolingDown: (email, cooldownMs, reason) =>
                rateLimits.markAccountCoolingDown(accounts, email, cooldownMs, reason),
            async getTokenForAccount(acc) {
                calls.push(['getTokenForAccount', acc.email]);
                if (tokenFor) return tokenFor(acc);
                return `token-${acc.email}`;
            },
            async getProjectForAccount(acc) {
                calls.push(['getProjectForAccount', acc.email]);
                return `project-${acc.email}`;
            },
            markRateLimited(email, resetMs, modelId) {
                calls.push(['markRateLimited', email, resetMs, modelId]);
                return rateLimits.markRateLimited(accounts, email, resetMs, modelId);
            },
            markInvalid(email, reason, verifyUrl) {
                calls.push(['markInvalid', email, reason, verifyUrl]);
                return rateLimits.markInvalid(accounts, email, reason, verifyUrl);
            },
            notifySuccess(acc, model) {
                calls.push(['notifySuccess', acc.email, model]);
                if (acc?.email) rateLimits.resetConsecutiveFailures(accounts, acc.email);
            },
            notifyRateLimit(acc, model) { calls.push(['notifyRateLimit', acc.email, model]); },
            notifyFailure(acc, model) { calls.push(['notifyFailure', acc.email, model]); },
            getConsecutiveFailures: (email) => rateLimits.getConsecutiveFailures(accounts, email),
            incrementConsecutiveFailures(email) {
                calls.push(['incrementConsecutiveFailures', email]);
                return rateLimits.incrementConsecutiveFailures(accounts, email);
            },
            clearTokenCache(email) { calls.push(['clearTokenCache', email]); },
            clearProjectCache(email) { calls.push(['clearProjectCache', email]); }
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

    const emptySseResponse = () => new Response('', {
        status: 200,
        headers: { 'content-type': 'text/event-stream' }
    });

    const modelsListResponse = () => new Response(JSON.stringify({
        models: { 'gemini-2.5-flash': { displayName: 'Gemini 2.5 Flash' } }
    }), { status: 200, headers: { 'content-type': 'application/json' } });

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
            { email: 'limited@example.com', enabled: true }
        ]);
        am.markRateLimited('limited@example.com', 25_000, request.model);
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

    await test('sendMessage: pinned + tracked cooldown (real rate-limits.js) rejects immediately with 429', async () => {
        const am = makeAccountManager([
            { email: 'free@example.com', enabled: true },
            { email: 'cool@example.com', enabled: true }
        ]);
        am.markAccountCoolingDown('cool@example.com', 15_000);
        let fetches = 0;
        global.fetch = async () => { fetches++; return okJsonResponse(); };
        let err;
        try {
            await sendMessage(request, am, false, { account: 'cool@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs > 10_000 && err.retryAfterMs <= 15_000, `retryAfterMs=${err.retryAfterMs}`);
        assert(fetches === 0, `expected 0 fetches, got ${fetches}`);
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

    await test('sendMessage: Google 429 with no reset time uses recorded smart backoff for retryAfterMs (fix 3)', async () => {
        const am = makeAccountManager([{ email: 'pinned@example.com', enabled: true }]);
        // Prior failure pushes QUOTA_EXHAUSTED to tier 1 (300s) so it differs from the 60s fallback
        am.incrementConsecutiveFailures('pinned@example.com');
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
        const expectedBackoffMs = QUOTA_EXHAUSTED_BACKOFF_TIERS_MS[1];
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs === expectedBackoffMs, `expected ${expectedBackoffMs}ms, got ${err.retryAfterMs}`);
        const rlInfo = am.getRateLimitInfo('pinned@example.com', request.model);
        assert(rlInfo.actualResetMs === expectedBackoffMs, `recorded ${rlInfo.actualResetMs}ms vs expected ${expectedBackoffMs}ms`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && mapped.headers['retry-after'] === String(expectedBackoffMs / 1000), JSON.stringify(mapped));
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

    // ── Fixes 1-4 & pinned 5xx (non-streaming) ────────────────────────────

    await test('sendMessage: pinned 429 capacity retries exhausted -> 429 matching recorded backoff (fix 1)', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        let fetches = 0;
        global.fetch = async () => {
            fetches++;
            return new Response(
                JSON.stringify({
                    error: {
                        code: 429,
                        status: 'RESOURCE_EXHAUSTED',
                        message: 'MODEL_CAPACITY_EXHAUSTED',
                        details: [{ metadata: { quotaResetDelay: '5ms' } }]
                    }
                }),
                { status: 429 }
            );
        };
        let err;
        try {
            await sendMessage(request, am, true, { account: 'pinned@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs === BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED,
            `expected ${BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED}ms, got ${err.retryAfterMs}`);
        const rlInfo = am.getRateLimitInfo('pinned@example.com', request.model);
        assert(rlInfo.isRateLimited && rlInfo.actualResetMs === BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED,
            `recorded state mismatch: ${JSON.stringify(rlInfo)}`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && mapped.body.error.type === 'rate_limit_error', JSON.stringify(mapped));
        assert(mapped.headers['retry-after'] === String(BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED / 1000), JSON.stringify(mapped.headers));
        assert(fetches === 3, `expected 1 + maxCapacityRetries(2) = 3 fetches, got ${fetches}`);
        assert(!am.calls.some(([n, email]) => n === 'getTokenForAccount' && email === 'other@example.com'), 'must not touch other account');
    });

    await test('sendMessage: pinned 503 CAPACITY_EXHAUSTED retries exhausted -> 429 matching recorded backoff (fix 1)', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        global.fetch = async () => new Response(
            JSON.stringify({ error: { code: 503, message: 'MODEL_CAPACITY_EXHAUSTED' } }),
            { status: 503 }
        );
        let err;
        try {
            await sendMessage(request, am, true, { account: 'pinned@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs === BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED, `got ${err.retryAfterMs}`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && mapped.headers['retry-after'] === String(BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED / 1000), JSON.stringify(mapped));
        assert(!am.calls.some(([n, email]) => n === 'getTokenForAccount' && email === 'other@example.com'), 'must not touch other account');
    });

    await test('sendMessage: pinned 403 VALIDATION_REQUIRED -> 401 PinnedAccountError (fix 2)', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        global.fetch = async () => new Response(
            JSON.stringify({ error: { code: 403, message: 'VALIDATION_REQUIRED: please verify' } }),
            { status: 403 }
        );
        let err;
        try {
            await sendMessage(request, am, false, { account: 'pinned@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountError, `expected PinnedAccountError, got ${err}`);
        assert(err.statusCode === 401 && err.errorType === 'authentication_error', JSON.stringify(err));
        const mapped = toErrorResponse(err);
        assert(mapped.status === 401 && mapped.body.error.type === 'authentication_error', JSON.stringify(mapped));
        assert(am.accounts[1].isInvalid === true, 'account must be marked invalid');
        assert(!am.calls.some(([n, email]) => n === 'getTokenForAccount' && email === 'other@example.com'), 'must not touch other account');
    });

    await test('sendMessage: pinned all-endpoint transient 401 -> 401 PinnedAccountError, not 500 (fix 4a)', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        let fetches = 0;
        global.fetch = async () => {
            fetches++;
            return new Response(
                JSON.stringify({ error: { code: 401, message: 'Invalid Credentials' } }),
                { status: 401 }
            );
        };
        let err;
        try {
            await sendMessage(request, am, false, { account: 'pinned@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountError, `expected PinnedAccountError, got ${err}`);
        assert(err.statusCode === 401 && err.errorType === 'authentication_error', JSON.stringify(err));
        const mapped = toErrorResponse(err);
        assert(mapped.status === 401 && mapped.body.error.type === 'authentication_error', JSON.stringify(mapped));
        assert(am.accounts[1].isInvalid !== true, 'transient 401 must not mark account invalid');
        assert(fetches === 2, `expected 2 endpoint fetches, got ${fetches}`);
        assert(!am.calls.some(([n, email]) => n === 'getTokenForAccount' && email === 'other@example.com'), 'must not touch other account');
    });

    await test('sendMessage: pinned non-capacity 5xx does not switch to another account', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        let fetches = 0;
        global.fetch = async () => {
            fetches++;
            return new Response('Internal error', { status: 500 });
        };
        let err;
        try {
            await sendMessage(request, am, true, { account: 'pinned@example.com' });
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err && !(err instanceof PinnedAccountRateLimitedError), `expected 5xx error, got ${err}`);
        assert(toErrorResponse(err).status === 500, `expected 500, got ${toErrorResponse(err).status}`);
        assert(fetches === 2, `expected 2 endpoint fetches on pinned account only, got ${fetches}`);
        assert(!am.calls.some(([n]) => n === 'selectAccount'), 'selectAccount must not be called');
        assert(!am.calls.some(([n, email]) => n === 'getTokenForAccount' && email === 'other@example.com'), 'must not touch other account');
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
            { email: 'limited@example.com', enabled: true }
        ]);
        am.markRateLimited('limited@example.com', 12_300, request.model);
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

    await test('sendMessageStream: pinned 429 capacity retries exhausted -> 429 matching recorded backoff (fix 1)', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        global.fetch = async () => new Response(
            JSON.stringify({
                error: {
                    code: 429,
                    status: 'RESOURCE_EXHAUSTED',
                    message: 'MODEL_CAPACITY_EXHAUSTED',
                    details: [{ metadata: { quotaResetDelay: '5ms' } }]
                }
            }),
            { status: 429 }
        );
        let err;
        try {
            for await (const _ of sendMessageStream(request, am, true, { account: 'pinned@example.com' })) { /* drain */ }
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs === BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED, `got ${err.retryAfterMs}`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && mapped.headers['retry-after'] === String(BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED / 1000), JSON.stringify(mapped));
    });

    await test('sendMessageStream: pinned 529 CAPACITY_EXHAUSTED retries exhausted -> 429 matching recorded backoff (fix 1)', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        global.fetch = async () => new Response(
            JSON.stringify({ error: { code: 529, message: 'MODEL_CAPACITY_EXHAUSTED' } }),
            { status: 529 }
        );
        let err;
        try {
            for await (const _ of sendMessageStream(request, am, true, { account: 'pinned@example.com' })) { /* drain */ }
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs === BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED, `got ${err.retryAfterMs}`);
        const mapped = toErrorResponse(err);
        assert(mapped.status === 429 && mapped.headers['retry-after'] === String(BACKOFF_BY_ERROR_TYPE.MODEL_CAPACITY_EXHAUSTED / 1000), JSON.stringify(mapped));
    });

    await test('sendMessageStream: pinned 403 VALIDATION_REQUIRED -> 401 PinnedAccountError (fix 2)', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        global.fetch = async () => new Response(
            JSON.stringify({ error: { code: 403, message: 'VALIDATION_REQUIRED: verify your account' } }),
            { status: 403 }
        );
        let err;
        try {
            for await (const _ of sendMessageStream(request, am, false, { account: 'pinned@example.com' })) { /* drain */ }
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountError && err.statusCode === 401, `expected 401 PinnedAccountError, got ${err}`);
        assert(toErrorResponse(err).status === 401, JSON.stringify(toErrorResponse(err)));
        assert(am.accounts[1].isInvalid === true, 'account must be marked invalid');
    });

    await test('sendMessageStream: pinned all-endpoint transient 401 -> 401 PinnedAccountError, not 500 (fix 4a)', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        global.fetch = async () => new Response(
            JSON.stringify({ error: { code: 401, message: 'Request had invalid authentication credentials' } }),
            { status: 401 }
        );
        let err;
        try {
            for await (const _ of sendMessageStream(request, am, false, { account: 'pinned@example.com' })) { /* drain */ }
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountError && err.statusCode === 401, `expected 401 PinnedAccountError, got ${err}`);
        assert(toErrorResponse(err).status === 401, JSON.stringify(toErrorResponse(err)));
        assert(am.accounts[1].isInvalid !== true, 'transient 401 must not mark account invalid');
    });

    await test('sendMessageStream: pinned refetch transient 401 retries once with fresh token -> succeeds (fix 4b)', async () => {
        let tokenGen = 0;
        const am = makeAccountManager(
            [
                { email: 'other@example.com', enabled: true },
                { email: 'pinned@example.com', enabled: true }
            ],
            { tokenFor: () => `token-v${++tokenGen}` }
        );
        const seenAuthHeaders = [];
        let fetches = 0;
        global.fetch = async (_url, init) => {
            fetches++;
            seenAuthHeaders.push(init?.headers?.Authorization);
            if (fetches === 1) return emptySseResponse();
            if (fetches === 2) {
                return new Response(
                    JSON.stringify({ error: { code: 401, message: 'Invalid Credentials' } }),
                    { status: 401 }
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
        assert(events.includes('message_stop'), `expected successful stream, got ${JSON.stringify(events)}`);
        assert(fetches === 3, `expected 3 fetches (empty, 401, fresh-token retry), got ${fetches}`);
        assert(seenAuthHeaders[0] === 'Bearer token-v1' && seenAuthHeaders[1] === 'Bearer token-v1' && seenAuthHeaders[2] === 'Bearer token-v2',
            `expected fresh token on retry, saw ${JSON.stringify(seenAuthHeaders)}`);
        assert(am.calls.some(([n, email]) => n === 'clearTokenCache' && email === 'pinned@example.com'), 'must clear token cache before refresh');
        assert(am.accounts[1].isInvalid !== true, 'must not mark account invalid');
    });

    await test('sendMessageStream: pinned refetch transient 401 still 401 after refresh -> 401 PinnedAccountError (fix 4b)', async () => {
        let tokenGen = 0;
        const am = makeAccountManager(
            [{ email: 'pinned@example.com', enabled: true }],
            { tokenFor: () => `token-v${++tokenGen}` }
        );
        const seenAuthHeaders = [];
        let fetches = 0;
        global.fetch = async (_url, init) => {
            fetches++;
            seenAuthHeaders.push(init?.headers?.Authorization);
            if (fetches === 1) return emptySseResponse();
            return new Response(
                JSON.stringify({ error: { code: 401, message: 'Invalid Credentials' } }),
                { status: 401 }
            );
        };
        let err;
        try {
            for await (const _ of sendMessageStream(request, am, false, { account: 'pinned@example.com' })) { /* drain */ }
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err instanceof PinnedAccountError && err.statusCode === 401, `expected 401 PinnedAccountError, got ${err}`);
        assert(fetches === 3, `expected 3 fetches (empty, 401, one fresh-token retry 401), got ${fetches}`);
        assert(seenAuthHeaders[2] === 'Bearer token-v2', `expected fresh token on retry, saw ${JSON.stringify(seenAuthHeaders)}`);
        assert(am.accounts[0].isInvalid !== true, 'transient 401 must not mark account invalid');
    });

    await test('sendMessageStream: pinned 429 during refetch with no reset time uses smart backoff for retryAfterMs (fix 3)', async () => {
        const am = makeAccountManager([{ email: 'pinned@example.com', enabled: true }]);
        am.incrementConsecutiveFailures('pinned@example.com');
        let fetches = 0;
        global.fetch = async () => {
            fetches++;
            if (fetches === 1) return emptySseResponse();
            return new Response(
                JSON.stringify({ error: { code: 429, status: 'RESOURCE_EXHAUSTED', message: 'Quota exhausted' } }),
                { status: 429 }
            );
        };
        let err;
        try {
            for await (const _ of sendMessageStream(request, am, false, { account: 'pinned@example.com' })) { /* drain */ }
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        const expectedBackoffMs = QUOTA_EXHAUSTED_BACKOFF_TIERS_MS[1];
        assert(err instanceof PinnedAccountRateLimitedError, `expected PinnedAccountRateLimitedError, got ${err}`);
        assert(err.retryAfterMs === expectedBackoffMs, `expected ${expectedBackoffMs}ms, got ${err.retryAfterMs}`);
    });

    await test('sendMessageStream: pinned non-capacity 5xx does not switch to another account', async () => {
        const am = makeAccountManager([
            { email: 'other@example.com', enabled: true },
            { email: 'pinned@example.com', enabled: true }
        ]);
        let fetches = 0;
        global.fetch = async () => {
            fetches++;
            return new Response('Internal server error', { status: 500 });
        };
        let err;
        try {
            for await (const _ of sendMessageStream(request, am, true, { account: 'pinned@example.com' })) { /* drain */ }
        } catch (e) {
            err = e;
        } finally {
            global.fetch = realFetch;
        }
        assert(err && !(err instanceof PinnedAccountRateLimitedError), `expected 5xx error, got ${err}`);
        assert(toErrorResponse(err).status === 500, `expected 500, got ${toErrorResponse(err).status}`);
        assert(fetches === 2, `expected 2 endpoint fetches on pinned account only, got ${fetches}`);
        assert(!am.calls.some(([n]) => n === 'selectAccount'), 'selectAccount must not be called');
        assert(!am.calls.some(([n, email]) => n === 'getTokenForAccount' && email === 'other@example.com'), 'must not touch other account');
    });

    // ── Route-level tests against real Express app from src/server.js ─────

    const server = await new Promise((resolve) => {
        const s = app.listen(0, '127.0.0.1', () => resolve(s));
    });
    const port = server.address().port;

    function resetServerAccounts() {
        for (const acc of serverAccountManager.getAllAccounts()) {
            acc.modelRateLimits = {};
            acc.isInvalid = false;
            acc.invalidReason = null;
            acc.consecutiveFailures = 0;
            delete acc.coolingDownUntil;
            delete acc.cooldownReason;
        }
    }

    try {
        await test('route POST /v1/messages (non-streaming): passes pinned account to handler (uses beta token)', async () => {
            resetServerAccounts();
            const authSeen = [];
            global.fetch = async (url, init) => {
                if (String(url).includes('fetchAvailableModels')) return modelsListResponse();
                authSeen.push(init?.headers?.Authorization);
                return okJsonResponse();
            };
            try {
                const res = await httpPostJson(
                    port,
                    '/v1/messages',
                    { 'x-api-key': 'test-pin-secret', 'x-antigravity-account': 'beta@example.com' },
                    request
                );
                assert(res.status === 200, `expected 200, got ${res.status}: ${res.raw}`);
                assert(res.json?.content?.[0]?.text === 'ok', res.raw);
                assert(authSeen.length === 1 && authSeen[0] === 'Bearer token-beta', `saw auth: ${JSON.stringify(authSeen)}`);
            } finally {
                global.fetch = realFetch;
            }
        });

        await test('route POST /v1/messages (non-streaming): pinned 429 returns 429 with retry-after', async () => {
            resetServerAccounts();
            global.fetch = async (url) => {
                if (String(url).includes('fetchAvailableModels')) return modelsListResponse();
                return new Response(
                    JSON.stringify({ error: { code: 429, status: 'RESOURCE_EXHAUSTED', message: 'QUOTA_EXHAUSTED' } }),
                    { status: 429, headers: { 'retry-after': '37' } }
                );
            };
            try {
                const res = await httpPostJson(
                    port,
                    '/v1/messages',
                    { 'x-api-key': 'test-pin-secret', 'x-antigravity-account': 'beta@example.com' },
                    request
                );
                assert(res.status === 429, `expected 429, got ${res.status}: ${res.raw}`);
                assert(res.headers['retry-after'] === '37', `expected retry-after 37, got ${res.headers['retry-after']}`);
                assert(res.json?.error?.type === 'rate_limit_error', res.raw);
            } finally {
                global.fetch = realFetch;
            }
        });

        await test('route POST /v1/messages (streaming): pinned 429 returns 429 with retry-after before SSE headers', async () => {
            resetServerAccounts();
            global.fetch = async (url) => {
                if (String(url).includes('fetchAvailableModels')) return modelsListResponse();
                return new Response(
                    JSON.stringify({
                        error: {
                            code: 429,
                            status: 'RESOURCE_EXHAUSTED',
                            message: 'Quota exhausted',
                            details: [{ metadata: { quotaResetDelay: '22.4s' } }]
                        }
                    }),
                    { status: 429 }
                );
            };
            try {
                const res = await httpPostJson(
                    port,
                    '/v1/messages',
                    { 'x-api-key': 'test-pin-secret', 'x-antigravity-account': 'beta@example.com' },
                    { ...request, stream: true }
                );
                assert(res.status === 429, `expected 429, got ${res.status}: ${res.raw}`);
                assert(res.headers['retry-after'] === '23', `expected retry-after 23, got ${res.headers['retry-after']}`);
                assert(res.json?.error?.type === 'rate_limit_error', res.raw);
            } finally {
                global.fetch = realFetch;
            }
        });

        await test('route POST /v1/messages: pinned request does not call resetAllRateLimits when all accounts are limited', async () => {
            resetServerAccounts();
            // Mark EVERY account rate-limited for this model
            serverAccountManager.markRateLimited('alpha@example.com', 30_000, request.model);
            serverAccountManager.markRateLimited('beta@example.com', 25_000, request.model);
            let resetCalled = 0;
            const origReset = serverAccountManager.resetAllRateLimits.bind(serverAccountManager);
            serverAccountManager.resetAllRateLimits = () => {
                resetCalled++;
                return origReset();
            };
            global.fetch = async (url) => {
                if (String(url).includes('fetchAvailableModels')) return modelsListResponse();
                throw new Error('unexpected upstream call for rate-limited pinned account');
            };
            try {
                const res = await httpPostJson(
                    port,
                    '/v1/messages',
                    { 'x-api-key': 'test-pin-secret', 'x-antigravity-account': 'beta@example.com' },
                    request
                );
                assert(res.status === 429, `expected 429, got ${res.status}: ${res.raw}`);
                assert(Number(res.headers['retry-after']) >= 20, `retry-after=${res.headers['retry-after']}`);
                assert(resetCalled === 0, `resetAllRateLimits must not be called for pinned request, called ${resetCalled} times`);
                assert(serverAccountManager.getRateLimitInfo('alpha@example.com', request.model).isRateLimited,
                    'other account rate-limit state must remain intact');
            } finally {
                serverAccountManager.resetAllRateLimits = origReset;
                global.fetch = realFetch;
            }
        });

        await test('route POST /v1/messages: pinned 401-like error skips global cache clear and forceRefresh (fix 4c)', async () => {
            resetServerAccounts();
            let globalTokenClear = 0;
            let globalProjectClear = 0;
            let authPortFetches = 0;

            const origClearToken = serverAccountManager.clearTokenCache.bind(serverAccountManager);
            const origClearProject = serverAccountManager.clearProjectCache.bind(serverAccountManager);
            const origGetProject = serverAccountManager.getProjectForAccount.bind(serverAccountManager);

            serverAccountManager.clearTokenCache = (email = null) => {
                if (email === null) globalTokenClear++;
                return origClearToken(email);
            };
            serverAccountManager.clearProjectCache = (email = null) => {
                if (email === null) globalProjectClear++;
                return origClearProject(email);
            };
            // Throw a raw non-PinnedAccountError whose message maps to authentication_error in parseError
            serverAccountManager.getProjectForAccount = async () => {
                throw new Error('401 UNAUTHENTICATED from backend');
            };

            global.fetch = async (url) => {
                if (String(url).includes('fetchAvailableModels')) return modelsListResponse();
                if (String(url).includes(':9092')) {
                    authPortFetches++;
                    return new Response('', { status: 500 });
                }
                return okJsonResponse();
            };

            try {
                const res = await httpPostJson(
                    port,
                    '/v1/messages',
                    { 'x-api-key': 'test-pin-secret', 'x-antigravity-account': 'beta@example.com' },
                    request
                );
                assert(res.status === 401, `expected 401, got ${res.status}: ${res.raw}`);
                assert(res.json?.error?.type === 'authentication_error', res.raw);
                assert(globalTokenClear === 0, `clearTokenCache() must not be called globally, called ${globalTokenClear} times`);
                assert(globalProjectClear === 0, `clearProjectCache() must not be called globally, called ${globalProjectClear} times`);
                assert(authPortFetches === 0, `forceRefresh() must not be called for pinned request, saw ${authPortFetches} auth-port fetches`);
            } finally {
                serverAccountManager.clearTokenCache = origClearToken;
                serverAccountManager.clearProjectCache = origClearProject;
                serverAccountManager.getProjectForAccount = origGetProject;
                global.fetch = realFetch;
            }
        });
    } finally {
        await new Promise((resolve) => server.close(resolve));
    }

    console.log(`\n${passed} passed, ${failed} failed`);
    fs.rmSync(tempHome, { recursive: true, force: true });
    process.exit(failed > 0 ? 1 : 0);
}

runTests().catch((e) => {
    console.error(e);
    fs.rmSync(tempHome, { recursive: true, force: true });
    process.exit(1);
});
