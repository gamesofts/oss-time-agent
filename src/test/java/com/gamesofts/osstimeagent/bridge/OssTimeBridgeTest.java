package com.gamesofts.osstimeagent.bridge;

import org.junit.Assert;
import org.junit.Test;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

public class OssTimeBridgeTest {
    @Test
    public void testResolveTickOffsetMillisFallsBackToSdkBeforeAuthoritativeSync() {
        OssTimeBridge.resetPreSyncStateForTest();

        Assert.assertEquals(1234L, OssTimeBridge.resolveTickOffsetMillis(1234L));
    }

    @Test
    public void testResignForRetrySyncsTickOffsetAndClearsHeaders() {
        OssTimeBridge.resetPreSyncStateForTest();

        FakeClientConfiguration cfg = new FakeClientConfiguration();
        cfg.tickOffset = 12345L;
        FakeServiceClient client = new FakeServiceClient(cfg);
        FakeRequestMessage req = new FakeRequestMessage();
        req.headers.put("Date", "old");
        req.headers.put("Authorization", "old");
        req.headers.put("x-oss-date", "old");
        req.headers.put("x-oss-content-sha256", "old");

        FakeSigner signer = new FakeSigner();
        FakeSigner handler = new FakeSigner();
        FakeExecutionContext ctx = new FakeExecutionContext();
        ctx.signer = signer;
        ctx.signerHandlers.add(handler);

        OssTimeBridge.resignForRetry(client, req, ctx, 1);

        Assert.assertEquals(12345L, signer.signerParams.tickOffset);
        Assert.assertEquals(12345L, handler.signerParams.tickOffset);
        Assert.assertEquals(1, signer.signCalls);
        Assert.assertEquals(1, handler.signCalls);
        Assert.assertFalse(req.headers.containsKey("Date"));
        Assert.assertFalse(req.headers.containsKey("Authorization"));
        Assert.assertEquals(Boolean.TRUE, req.signedMarker);
    }

    @Test
    public void testResolveTickOffsetMillisUsesDynamicOffsetAfterPreSyncSuccess() throws Exception {
        final com.gamesofts.osstimeagent.time.RealTimeClock clock = new com.gamesofts.osstimeagent.time.RealTimeClock();
        OssTimeBridge.installClock(clock);
        OssTimeBridge.installEndpointTimeSyncerForTest(new OssTimeBridge.EndpointTimeSyncer() {
            public com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult sync(URI endpoint, com.gamesofts.osstimeagent.time.RealTimeClock c) {
                long t = System.currentTimeMillis() + 5000L;
                c.updateBaseTimeAuthoritative(t);
                return com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult.success(t, "HEAD");
            }
        });
        OssTimeBridge.resetPreSyncStateForTest();

        FakeClientConfiguration cfg = new FakeClientConfiguration();
        FakeServiceClient client = new FakeServiceClient(cfg);
        FakeExecutionContext ctx = new FakeExecutionContext();
        ctx.signer = new FakeSigner();
        FakeRequestMessage req = new FakeRequestMessage();
        req.endpoint = new URI("https://oss-cn-shanghai.aliyuncs.com/");

        OssTimeBridge.beforeInitialSign(client, req, ctx);

        long expected = OssTimeBridge.currentTickOffsetMillis();
        long resolved = OssTimeBridge.resolveTickOffsetMillis(-777777L);

        Assert.assertTrue(Math.abs(resolved - expected) < 200L);
        Assert.assertTrue(resolved > 1000L);
        Assert.assertNotEquals(-777777L, resolved);
    }

    @Test
    public void testResignForRetryUsesDynamicOffsetAfterPreSyncSuccess() throws Exception {
        final long target = System.currentTimeMillis() + 8000L;
        final com.gamesofts.osstimeagent.time.RealTimeClock clock = new com.gamesofts.osstimeagent.time.RealTimeClock();
        OssTimeBridge.installClock(clock);
        OssTimeBridge.installEndpointTimeSyncerForTest(new OssTimeBridge.EndpointTimeSyncer() {
            public com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult sync(URI endpoint, com.gamesofts.osstimeagent.time.RealTimeClock c) {
                c.updateBaseTimeAuthoritative(target);
                return com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult.success(target, "HEAD");
            }
        });
        OssTimeBridge.resetPreSyncStateForTest();

        FakeClientConfiguration cfg = new FakeClientConfiguration();
        FakeServiceClient client = new FakeServiceClient(cfg);
        FakeExecutionContext ctx = new FakeExecutionContext();
        FakeSigner signer = new FakeSigner();
        ctx.signer = signer;
        FakeRequestMessage req = new FakeRequestMessage();
        req.endpoint = new URI("https://oss-cn-shanghai.aliyuncs.com/");

        OssTimeBridge.beforeInitialSign(client, req, ctx);

        cfg.tickOffset = 123L;
        req.headers.put("Date", "old");
        req.headers.put("Authorization", "old");

        OssTimeBridge.resignForRetry(client, req, ctx, 1);

        long expected = OssTimeBridge.currentTickOffsetMillis();
        Assert.assertTrue(Math.abs(signer.signerParams.tickOffset - expected) < 200L);
        Assert.assertNotEquals(123L, signer.signerParams.tickOffset);
    }

    @Test
    public void testBeforeInitialSignPreSyncOnlyOnceGloballyAfterSuccess() throws Exception {
        final AtomicInteger calls = new AtomicInteger();
        final com.gamesofts.osstimeagent.time.RealTimeClock clock = new com.gamesofts.osstimeagent.time.RealTimeClock();
        OssTimeBridge.installClock(clock);
        OssTimeBridge.installEndpointTimeSyncerForTest(new OssTimeBridge.EndpointTimeSyncer() {
            public com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult sync(URI endpoint, com.gamesofts.osstimeagent.time.RealTimeClock c) {
                calls.incrementAndGet();
                long t = System.currentTimeMillis() + 3000L;
                c.updateBaseTimeAuthoritative(t);
                return com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult.success(t, "HEAD");
            }
        });
        OssTimeBridge.resetPreSyncStateForTest();

        FakeClientConfiguration cfg = new FakeClientConfiguration();
        FakeServiceClient client = new FakeServiceClient(cfg);
        FakeExecutionContext ctx = new FakeExecutionContext();
        ctx.signer = new FakeSigner();
        ctx.signerHandlers.add(new FakeSigner());
        FakeRequestMessage req = new FakeRequestMessage();
        req.endpoint = new URI("https://oss-cn-hangzhou.aliyuncs.com/");

        OssTimeBridge.beforeInitialSign(client, req, ctx);
        req.endpoint = new URI("https://oss-cn-shanghai.aliyuncs.com/");
        OssTimeBridge.beforeInitialSign(client, req, ctx);
        OssTimeBridge.beforeInitialSign(client, req, ctx);

        Assert.assertEquals(1, calls.get());
        Assert.assertTrue(clock.currentTickOffsetMillis() > 0L);
        Assert.assertEquals(cfg.tickOffset, ctx.signer.signerParams.tickOffset);
        Assert.assertTrue(cfg.lastSetTickOffsetArg > System.currentTimeMillis());
    }

    @Test
    public void testBeforeInitialSignConcurrentPreSyncIsIdempotentGlobally() throws Exception {
        final AtomicInteger calls = new AtomicInteger();
        OssTimeBridge.installClock(new com.gamesofts.osstimeagent.time.RealTimeClock());
        OssTimeBridge.installEndpointTimeSyncerForTest(new OssTimeBridge.EndpointTimeSyncer() {
            public com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult sync(URI endpoint, com.gamesofts.osstimeagent.time.RealTimeClock c) throws Exception {
                calls.incrementAndGet();
                Thread.sleep(50L);
                long t = System.currentTimeMillis();
                c.updateBaseTimeAuthoritative(t);
                return com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult.success(t, "HEAD");
            }
        });
        OssTimeBridge.resetPreSyncStateForTest();

        final FakeClientConfiguration cfg = new FakeClientConfiguration();
        final FakeServiceClient client = new FakeServiceClient(cfg);
        final FakeExecutionContext ctx = new FakeExecutionContext();
        ctx.signer = new FakeSigner();
        final FakeRequestMessage req = new FakeRequestMessage();
        req.endpoint = new URI("https://oss-cn-shanghai.aliyuncs.com/");
        final CountDownLatch start = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(4);

        int i;
        for (i = 0; i < 4; i++) {
            new Thread(new Runnable() {
                public void run() {
                    try {
                        start.await();
                        OssTimeBridge.beforeInitialSign(client, req, ctx);
                    } catch (Throwable ignore) {
                    } finally {
                        done.countDown();
                    }
                }
            }).start();
        }

        start.countDown();
        done.await();
        Assert.assertEquals(1, calls.get());
    }

    @Test
    public void testBeforeInitialSignFailureCanRetryGlobally() throws Exception {
        final AtomicInteger calls = new AtomicInteger();
        OssTimeBridge.installClock(new com.gamesofts.osstimeagent.time.RealTimeClock());
        OssTimeBridge.installEndpointTimeSyncerForTest(new OssTimeBridge.EndpointTimeSyncer() {
            public com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult sync(URI endpoint, com.gamesofts.osstimeagent.time.RealTimeClock c) {
                calls.incrementAndGet();
                return com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult.failed();
            }
        });
        OssTimeBridge.resetPreSyncStateForTest();

        FakeRequestMessage req = new FakeRequestMessage();
        req.endpoint = new URI("https://oss-cn-qingdao.aliyuncs.com/");

        OssTimeBridge.beforeInitialSign(new Object(), req, new Object());
        OssTimeBridge.beforeInitialSign(new Object(), req, new Object());

        Assert.assertEquals(2, calls.get());
    }

    @Test
    public void testBeforeInitialSignPreSyncAppliesLargeBackwardTickOffsetToConfigAndSigner() throws Exception {
        final long now = System.currentTimeMillis();
        final long target = now - 24L * 60L * 60L * 1000L;
        OssTimeBridge.installClock(new com.gamesofts.osstimeagent.time.RealTimeClock());
        OssTimeBridge.installEndpointTimeSyncerForTest(new OssTimeBridge.EndpointTimeSyncer() {
            public com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult sync(URI endpoint, com.gamesofts.osstimeagent.time.RealTimeClock c) {
                c.updateBaseTimeAuthoritative(target);
                return com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult.success(target, "HEAD");
            }
        });
        OssTimeBridge.resetPreSyncStateForTest();

        FakeClientConfiguration cfg = new FakeClientConfiguration();
        FakeServiceClient client = new FakeServiceClient(cfg);
        FakeExecutionContext ctx = new FakeExecutionContext();
        FakeSigner signer = new FakeSigner();
        FakeSigner handler = new FakeSigner();
        ctx.signer = signer;
        ctx.signerHandlers.add(handler);
        FakeRequestMessage req = new FakeRequestMessage();
        req.endpoint = new URI("https://oss-cn-beijing.aliyuncs.com/");

        OssTimeBridge.beforeInitialSign(client, req, ctx);

        Assert.assertTrue(cfg.tickOffset < -23L * 60L * 60L * 1000L);
        Assert.assertTrue(Math.abs(cfg.lastSetTickOffsetArg - target) < 2000L);
        Assert.assertEquals(cfg.tickOffset, signer.signerParams.tickOffset);
        Assert.assertEquals(cfg.tickOffset, handler.signerParams.tickOffset);
    }

    @Test
    public void testResignForRetryRestoresValidDateHeaderForLegacySignerWithoutSignerParams() throws Exception {
        OssTimeBridge.resetPreSyncStateForTest();
        final long serverTime = System.currentTimeMillis() + 2L * 60L * 60L * 1000L;
        final com.gamesofts.osstimeagent.time.RealTimeClock clock = new com.gamesofts.osstimeagent.time.RealTimeClock();
        clock.updateBaseTimeAuthoritative(serverTime);
        OssTimeBridge.installClock(clock);

        FakeClientConfiguration cfg = new FakeClientConfiguration();
        cfg.setTickOffset(serverTime);
        FakeServiceClient client = new FakeServiceClient(cfg);
        FakeRequestMessage req = new FakeRequestMessage();
        req.headers.put("Date", "Thu, 01 Jan 1970 00:00:00 GMT");
        req.headers.put("Authorization", "OSS old:sig");

        FakeLegacySigner legacySigner = new FakeLegacySigner();
        FakeGenericExecutionContext ctx = new FakeGenericExecutionContext();
        ctx.signer = legacySigner;

        OssTimeBridge.resignForRetry(client, req, ctx, 1);

        Assert.assertEquals(1, legacySigner.signCalls);
        Assert.assertNotNull("Date must be populated before legacy signer signs", legacySigner.dateSeenDuringSign);
        Assert.assertTrue(legacySigner.dateSeenDuringSign.endsWith("GMT"));
        Assert.assertEquals(legacySigner.dateSeenDuringSign, req.headers.get("Date"));
        Assert.assertNotEquals("Thu, 01 Jan 1970 00:00:00 GMT", req.headers.get("Date"));
        Assert.assertEquals("OSS legacy:" + legacySigner.dateSeenDuringSign, req.headers.get("Authorization"));
    }

    @Test
    public void testBeforeInitialSignRefreshesDateHeaderForLegacySignerOnFirstAndSubsequentCalls() throws Exception {
        final long serverTime = System.currentTimeMillis() + 3L * 60L * 60L * 1000L;
        final com.gamesofts.osstimeagent.time.RealTimeClock clock = new com.gamesofts.osstimeagent.time.RealTimeClock();
        OssTimeBridge.installClock(clock);
        OssTimeBridge.installEndpointTimeSyncerForTest(new OssTimeBridge.EndpointTimeSyncer() {
            public com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult sync(URI endpoint, com.gamesofts.osstimeagent.time.RealTimeClock c) {
                c.updateBaseTimeAuthoritative(serverTime);
                return com.gamesofts.osstimeagent.time.OssEndpointTimeSync.SyncResult.success(serverTime, "HEAD");
            }
        });
        OssTimeBridge.resetPreSyncStateForTest();

        FakeClientConfiguration cfg = new FakeClientConfiguration();
        FakeServiceClient client = new FakeServiceClient(cfg);
        FakeGenericExecutionContext ctx = new FakeGenericExecutionContext();
        ctx.signer = new FakeLegacySigner();

        FakeRequestMessage req1 = new FakeRequestMessage();
        req1.endpoint = new URI("https://oss-cn-hangzhou.aliyuncs.com/");
        req1.headers.put("Date", "Thu, 01 Jan 1970 00:00:00 GMT");

        OssTimeBridge.beforeInitialSign(client, req1, ctx);
        String date1 = (String) req1.headers.get("Date");
        Assert.assertNotNull(date1);
        Assert.assertNotEquals("Thu, 01 Jan 1970 00:00:00 GMT", date1);
        Assert.assertTrue(date1.endsWith("GMT"));

        // Second request built with a stale lowercase/old Date header (e.g. after runtime clock jump)
        FakeRequestMessage req2 = new FakeRequestMessage();
        req2.endpoint = new URI("https://oss-cn-hangzhou.aliyuncs.com/");
        req2.headers.put("date", "Thu, 01 Jan 1970 00:00:00 GMT");

        OssTimeBridge.beforeInitialSign(client, req2, ctx);
        Assert.assertFalse("stale lowercase date header must be removed", req2.headers.containsKey("date"));
        String date2 = (String) req2.headers.get("Date");
        Assert.assertNotNull(date2);
        Assert.assertNotEquals("Thu, 01 Jan 1970 00:00:00 GMT", date2);
        Assert.assertTrue(date2.endsWith("GMT"));
    }

    @Test
    public void testOnRequestTimeTooSkewedExtractsServerTimeFromRawXmlAndResponseDate() throws Exception {
        OssTimeBridge.resetPreSyncStateForTest();
        final com.gamesofts.osstimeagent.time.RealTimeClock clock = new com.gamesofts.osstimeagent.time.RealTimeClock();
        OssTimeBridge.installClock(clock);

        FakeClientConfiguration cfg = new FakeClientConfiguration();
        FakeServiceClient client = new FakeServiceClient(cfg);

        FakeLegacyOssException ex = new FakeLegacyOssException(
                "<Error><Code>RequestTimeTooSkewed</Code><ServerTime>2030-05-06T07:08:09.000Z</ServerTime></Error>");

        OssTimeBridge.onRequestTimeTooSkewed(client, ex, new FakeRequestMessage(), null);

        long expected2030 = 1904281689000L; // 2030-05-06T07:08:09.000Z
        Assert.assertTrue(Math.abs(OssTimeBridge.currentTimeMillis() - expected2030) < 2000L);
        Assert.assertTrue(Math.abs(cfg.lastSetTickOffsetArg - expected2030) < 2000L);

        // Also test fallback to ResponseMessage Date header when exception has no XML/fields
        OssTimeBridge.resetPreSyncStateForTest();
        OssTimeBridge.installClock(new com.gamesofts.osstimeagent.time.RealTimeClock());
        FakeResponseMessage resp = new FakeResponseMessage();
        resp.headers.put("Date", "Mon, 06 May 2030 07:08:09 GMT");

        OssTimeBridge.onRequestTimeTooSkewed(client, new Object(), new FakeRequestMessage(), resp);
        Assert.assertTrue(Math.abs(OssTimeBridge.currentTimeMillis() - expected2030) < 2000L);
    }

    @Test
    public void testResignForRetryDoesNotModifyUrlSignatureRequest() {
        OssTimeBridge.resetPreSyncStateForTest();

        FakeClientConfiguration cfg = new FakeClientConfiguration();
        FakeServiceClient client = new FakeServiceClient(cfg);
        FakeRequestMessage req = new FakeRequestMessage();
        req.useUrlSignature = true;
        req.headers.put("Date", "keep-me");
        req.headers.put("Authorization", "keep-auth");

        FakeLegacySigner signer = new FakeLegacySigner();
        FakeGenericExecutionContext ctx = new FakeGenericExecutionContext();
        ctx.signer = signer;

        OssTimeBridge.resignForRetry(client, req, ctx, 1);

        Assert.assertEquals(0, signer.signCalls);
        Assert.assertEquals("keep-me", req.headers.get("Date"));
        Assert.assertEquals("keep-auth", req.headers.get("Authorization"));
    }

    public static final class FakeServiceClient {
        private final FakeClientConfiguration config;
        public FakeServiceClient(FakeClientConfiguration config) { this.config = config; }
        public FakeClientConfiguration getClientConfiguration() { return config; }
    }

    public static final class FakeClientConfiguration {
        long tickOffset;
        long lastSetTickOffsetArg;
        public long getTickOffset() { return tickOffset; }
        public void setTickOffset(long serverTimeMillis) {
            this.lastSetTickOffsetArg = serverTimeMillis;
            this.tickOffset = serverTimeMillis - System.currentTimeMillis();
        }
    }

    public static final class FakeExecutionContext {
        FakeSigner signer;
        List signerHandlers = new ArrayList();
        public FakeSigner getSigner() { return signer; }
        public List getSignerHandlers() { return signerHandlers; }
    }

    public static final class FakeGenericExecutionContext {
        Object signer;
        List signerHandlers = new ArrayList();
        public Object getSigner() { return signer; }
        public List getSignerHandlers() { return signerHandlers; }
    }

    public static final class FakeRequestMessage {
        Map headers = new HashMap();
        Boolean signedMarker;
        URI endpoint;
        boolean useUrlSignature;
        public Map getHeaders() { return headers; }
        public boolean isUseUrlSignature() { return useUrlSignature; }
        public URI getEndpoint() { return endpoint; }
    }

    public static final class FakeResponseMessage {
        Map headers = new HashMap();
        public Map getHeaders() { return headers; }
    }

    public static final class FakeLegacyOssException {
        private final String rawResponseError;
        public FakeLegacyOssException(String rawResponseError) { this.rawResponseError = rawResponseError; }
        public String getRawResponseError() { return rawResponseError; }
    }

    public static final class FakeSigner {
        public final FakeSignerParams signerParams = new FakeSignerParams();
        int signCalls;
        public void sign(Object request) {
            signCalls++;
            ((FakeRequestMessage) request).signedMarker = Boolean.TRUE;
        }
    }

    public static final class FakeLegacySigner {
        int signCalls;
        String dateSeenDuringSign;
        public void sign(Object request) {
            signCalls++;
            FakeRequestMessage req = (FakeRequestMessage) request;
            Object d = req.headers.get("Date");
            dateSeenDuringSign = d instanceof String ? (String) d : null;
            req.headers.put("Authorization", "OSS legacy:" + (dateSeenDuringSign == null ? "" : dateSeenDuringSign));
            req.signedMarker = Boolean.TRUE;
        }
    }

    public static final class FakeSignerParams {
        long tickOffset;
        public void setTickOffset(long tickOffset) { this.tickOffset = tickOffset; }
    }

}
