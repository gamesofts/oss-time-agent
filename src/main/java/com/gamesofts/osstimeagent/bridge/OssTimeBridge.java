package com.gamesofts.osstimeagent.bridge;

import com.gamesofts.osstimeagent.time.OssEndpointTimeSync;
import com.gamesofts.osstimeagent.time.RealTimeClock;
import com.gamesofts.osstimeagent.util.AgentLog;

import java.net.URI;
import java.lang.reflect.Method;
import java.lang.reflect.Field;
import java.text.SimpleDateFormat;
import java.util.Collections;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

public final class OssTimeBridge {
    interface EndpointTimeSyncer {
        OssEndpointTimeSync.SyncResult sync(URI endpoint, RealTimeClock clock) throws Exception;
    }

    private static final long PRESYNC_WAIT_TIMEOUT_MS = 2500L;
    private static final long SIGNER_DRIFT_RESYNC_THRESHOLD_MS = 1000L;

    private static volatile RealTimeClock clock = new RealTimeClock();
    private static volatile boolean resignRetryWarned;
    private static volatile long lastConfigTickOffsetLogged = Long.MIN_VALUE;
    private static volatile EndpointTimeSyncer endpointTimeSyncer = new EndpointTimeSyncer() {
        public OssEndpointTimeSync.SyncResult sync(URI endpoint, RealTimeClock c) throws Exception {
            return new OssEndpointTimeSync().sync(endpoint, c);
        }
    };
    private static final AtomicBoolean authoritativeClockReady = new AtomicBoolean(false);
    private static final AtomicBoolean globalPreSyncSucceeded = new AtomicBoolean(false);
    private static final AtomicBoolean globalPreSyncInFlight = new AtomicBoolean(false);
    private static final Object preSyncLock = new Object();
    private static final Object NULL_REFLECTION = new Object();
    private static final Map signMethodCache = new ConcurrentHashMap();
    private static final Map signerParamsFieldCache = new ConcurrentHashMap();
    private static final Map signerParamsSetTickOffsetMethodCache = new ConcurrentHashMap();
    private static final Map signerParamsGetTickOffsetMethodCache = new ConcurrentHashMap();
    private static final Map signerParamsTickOffsetFieldCache = new ConcurrentHashMap();
    private static final Set unsupportedSignerParamsClasses =
            Collections.newSetFromMap(new ConcurrentHashMap());
    private static final ThreadLocal suppressSdkTickOffsetHook = new ThreadLocal();

    private OssTimeBridge() {
    }

    public static void installClock(RealTimeClock c) {
        if (c != null) {
            clock = c;
        }
    }

    public static long currentTimeMillis() {
        RealTimeClock c = clock;
        if (c == null) {
            return System.currentTimeMillis();
        }
        return c.currentTimeMillis();
    }

    public static long currentTickOffsetMillis() {
        RealTimeClock c = clock;
        if (c == null) {
            return 0L;
        }
        return c.currentTickOffsetMillis();
    }

    public static long resolveTickOffsetMillis(long sdkTickOffset) {
        if (!authoritativeClockReady.get()) {
            return sdkTickOffset;
        }
        return currentTickOffsetMillis();
    }

    public static void beforeInitialSign(Object serviceClient, Object requestMessage, Object executionContext) {
        if (requestMessage == null) {
            return;
        }
        int preSyncOutcome = ensurePreSyncIfNeeded(serviceClient, requestMessage, executionContext);
        if (preSyncOutcome == 1) {
            // Pre-sync just succeeded in this call and already applied offset to config & signer.
            // Still ensure legacy signers (e.g. OSSRequestSigner without signerParams) get an updated Date header.
            ensureRequestDateForLegacySigner(requestMessage, executionContext, currentTickOffsetMillis(), true);
            return;
        }
        prepareRequestBeforeSign(serviceClient, requestMessage, executionContext, preSyncOutcome == 2);
    }

    /**
     * @return 0 if no pre-sync happened in this call, 1 if this call performed and succeeded pre-sync,
     *         2 if this call waited for another thread's in-flight pre-sync that succeeded.
     */
    private static int ensurePreSyncIfNeeded(Object serviceClient, Object requestMessage, Object executionContext) {
        if (globalPreSyncSucceeded.get()) {
            return 0;
        }
        URI endpoint;
        String endpointKey;
        try {
            endpoint = getRequestEndpoint(requestMessage);
            if (endpoint == null) {
                return 0;
            }
            endpointKey = endpointKey(endpoint);
            if (endpointKey == null || endpointKey.length() == 0) {
                return 0;
            }
        } catch (Throwable t) {
            AgentLog.debug("OSS pre-sync skipped: " + t.toString());
            return 0;
        }

        boolean isLeader = false;
        synchronized (preSyncLock) {
            if (globalPreSyncSucceeded.get()) {
                return 0;
            }
            if (!globalPreSyncInFlight.get()) {
                globalPreSyncInFlight.set(true);
                isLeader = true;
            } else {
                long deadline = System.currentTimeMillis() + PRESYNC_WAIT_TIMEOUT_MS;
                while (globalPreSyncInFlight.get()) {
                    long remaining = deadline - System.currentTimeMillis();
                    if (remaining <= 0L) {
                        break;
                    }
                    try {
                        preSyncLock.wait(remaining);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
                return globalPreSyncSucceeded.get() ? 2 : 0;
            }
        }

        if (!isLeader) {
            return 0;
        }

        try {
            EndpointTimeSyncer syncer = endpointTimeSyncer;
            RealTimeClock c = clock;
            OssEndpointTimeSync.SyncResult result = (syncer == null || c == null) ? null : syncer.sync(endpoint, c);
            if (result != null && result.isSuccess()) {
                long syncedNow = result.getEstimatedServerMillis();
                long tickOffset = currentTickOffsetMillis();
                boolean appliedToSdk = applyPreSyncTickOffset(serviceClient, executionContext, syncedNow, tickOffset);
                authoritativeClockReady.set(true);
                globalPreSyncSucceeded.set(true);
                if (appliedToSdk) {
                    onConfigTickOffsetUpdatedFromPreSync(tickOffset);
                }
                AgentLog.info("OSS endpoint pre-sync success: " + endpointKey
                        + ", tickOffset=" + tickOffset + "ms"
                        + ", time=" + syncedNow
                        + " (" + formatUtcTime(syncedNow) + ")"
                        + ", insecureHttps=" + result.isInsecureHttpsUsed()
                        + ", appliedToSdk=" + appliedToSdk
                        + (result.getMethodUsed() == null ? "" : ", method=" + result.getMethodUsed()));
                return 1;
            } else {
                String reason = result == null ? "sync result missing"
                        : (result.getFailureReason() == null ? "missing Date header or unsupported response"
                        : result.getFailureReason());
                logPreSyncFailure(endpointKey, reason, isPreSyncInsecureHttpsUsed(endpoint, result));
                return 0;
            }
        } catch (Throwable t) {
            logPreSyncFailure(endpointKey, t.toString(), false);
            return 0;
        } finally {
            synchronized (preSyncLock) {
                globalPreSyncInFlight.set(false);
                preSyncLock.notifyAll();
            }
        }
    }

    private static void prepareRequestBeforeSign(Object serviceClient, Object requestMessage,
                                                 Object executionContext, boolean forceSignerSync) {
        if (requestMessage == null || executionContext == null) {
            return;
        }
        try {
            if (isUseUrlSignature(requestMessage)) {
                return;
            }
            long configOffset = getConfigTickOffsetSafe(serviceClient);
            long resolvedOffset = resolveTickOffsetMillis(configOffset);
            boolean hasClockOffset = authoritativeClockReady.get() || resolvedOffset != 0L;

            if (!hasClockOffset) {
                if (!executionContextHasSignerParams(executionContext) && !hasAnyDateHeader(requestMessage)) {
                    setCanonicalRfc822DateHeader(requestMessage, System.currentTimeMillis());
                }
                return;
            }

            boolean signerManagesDate = syncSignerTickOffsetOnPrepare(executionContext, resolvedOffset, forceSignerSync);
            if (signerManagesDate) {
                removeNonCanonicalDateHeaders(requestMessage);
            } else {
                ensureRequestDateForLegacySigner(requestMessage, executionContext, resolvedOffset, false);
            }
        } catch (Throwable t) {
            AgentLog.debug("prepareRequestBeforeSign skipped: " + t.toString());
        }
    }

    private static void ensureRequestDateForLegacySigner(Object requestMessage, Object executionContext,
                                                         long resolvedOffset, boolean checkSignerParams) {
        if (requestMessage == null || executionContext == null) {
            return;
        }
        try {
            if (isUseUrlSignature(requestMessage)) {
                return;
            }
            if (checkSignerParams && executionContextHasSignerParams(executionContext)) {
                removeNonCanonicalDateHeaders(requestMessage);
                return;
            }
            Map headers = getRequestHeaders(requestMessage);
            if (headers == null) {
                return;
            }
            // Only preserve exclusive x-oss-date headers when no Date header exists.
            if (hasHeaderIgnoreCase(headers, "x-oss-date") && !hasHeaderIgnoreCase(headers, "Date")) {
                return;
            }
            long effectiveNow = effectiveNowMillis(resolvedOffset);
            setCanonicalRfc822DateHeader(headers, effectiveNow);
            AgentLog.debug("refreshed Date header before sign for legacy signer: " + headers.get("Date"));
        } catch (Throwable t) {
            AgentLog.debug("failed to refresh Date header for legacy signer: " + t.toString());
        }
    }

    public static void onRequestTimeTooSkewed(Object serviceClient, Object exception,
                                              Object requestMessage, Object responseMessage) {
        if (exception == null && responseMessage == null) {
            return;
        }
        try {
            long serverMillis = extractServerTimeMillis(exception, responseMessage);
            if (serverMillis <= 0L) {
                return;
            }
            RealTimeClock c = clock;
            if (c != null) {
                c.updateBaseTimeAuthoritative(serverMillis);
            }
            authoritativeClockReady.set(true);
            globalPreSyncSucceeded.set(true);
            long tickOffset = currentTickOffsetMillis();
            boolean appliedToConfig = false;
            if (serviceClient != null) {
                try {
                    appliedToConfig = setConfigServerTimeMillis(serviceClient, serverMillis);
                } catch (Throwable t) {
                    AgentLog.debug("failed to update client config tickOffset from RequestTimeTooSkewed: " + t.toString());
                }
            }
            if (appliedToConfig) {
                onConfigTickOffsetUpdatedFromSdk(tickOffset);
            }
            AgentLog.info("OSS clock corrected from RequestTimeTooSkewed: tickOffset=" + tickOffset + "ms"
                    + ", time=" + serverMillis
                    + " (" + formatUtcTime(serverMillis) + ")");
        } catch (Throwable t) {
            AgentLog.debug("failed to extract server time from RequestTimeTooSkewed: " + t.toString());
        }
    }

    public static void resignForRetry(Object serviceClient, Object requestMessage, Object executionContext, int retries) {
        if (retries <= 0 || serviceClient == null || requestMessage == null || executionContext == null) {
            return;
        }
        try {
            boolean useUrlSignature = isUseUrlSignature(requestMessage);
            if (useUrlSignature) {
                return;
            }

            long currentOffset = getConfigTickOffsetSafe(serviceClient);
            long resolvedOffset = resolveTickOffsetMillis(currentOffset);
            AgentLog.debug("resign retry with configTickOffset=" + currentOffset + "ms"
                    + ", resolvedTickOffset=" + resolvedOffset + "ms, retries=" + retries);

            boolean signerManagesDate = syncSignerTickOffset(executionContext, resolvedOffset);

            clearSignatureHeaders(requestMessage);

            if (!signerManagesDate) {
                // Legacy signers (e.g. OSSRequestSigner in OSS SDK < 3.15) do not populate the Date header
                // inside sign(); OSSRequestMessageBuilder sets Date once before sendRequestImpl().
                // Populate a fresh RFC 822 GMT Date header before re-signing so OSS does not reject the
                // retry with "OSS authentication requires a valid Date."
                long effectiveNow = effectiveNowMillis(resolvedOffset);
                setCanonicalRfc822DateHeader(requestMessage, effectiveNow);
            }

            Method getSigner = executionContext.getClass().getMethod("getSigner", new Class[0]);
            Object signer = getSigner.invoke(executionContext, new Object[0]);
            if (signer != null) {
                invokeSigner(signer, requestMessage);
            }

            Method getSignerHandlers = executionContext.getClass().getMethod("getSignerHandlers", new Class[0]);
            Object handlersObj = getSignerHandlers.invoke(executionContext, new Object[0]);
            if (handlersObj instanceof List) {
                List handlers = (List) handlersObj;
                for (Iterator it = handlers.iterator(); it.hasNext();) {
                    Object handler = it.next();
                    if (handler != null) {
                        invokeSigner(handler, requestMessage);
                    }
                }
            }
        } catch (Throwable t) {
            if (!resignRetryWarned) {
                resignRetryWarned = true;
                AgentLog.warn("failed to re-sign OSS request before retry; fallback to SDK behavior", t);
            } else {
                AgentLog.debug("failed to re-sign OSS request before retry: " + t.toString());
            }
        }
    }

    public static void onConfigTickOffsetUpdatedFromSdk(long offset) {
        Object suppressed = suppressSdkTickOffsetHook.get();
        if (Boolean.TRUE.equals(suppressed)) {
            return;
        }
        logConfigTickOffset("ServerTime", offset);
    }

    public static void onConfigTickOffsetUpdatedFromPreSync(long offset) {
        logConfigTickOffset("pre-sync", offset);
    }

    public static void onConfigTickOffsetUpdated(long offset) {
        onConfigTickOffsetUpdatedFromSdk(offset);
    }

    private static void logConfigTickOffset(String source, long offset) {
        if (lastConfigTickOffsetLogged != offset) {
            lastConfigTickOffsetLogged = offset;
            AgentLog.info("OSS config tickOffset updated (from " + source + "): " + offset + "ms");
        }
    }

    static void installEndpointTimeSyncerForTest(EndpointTimeSyncer syncer) {
        endpointTimeSyncer = syncer;
    }

    static void resetPreSyncStateForTest() {
        authoritativeClockReady.set(false);
        globalPreSyncSucceeded.set(false);
        globalPreSyncInFlight.set(false);
    }

    private static long effectiveNowMillis(long resolvedOffset) {
        if (authoritativeClockReady.get()) {
            return currentTimeMillis();
        }
        return System.currentTimeMillis() + resolvedOffset;
    }

    private static boolean isUseUrlSignature(Object requestMessage) {
        try {
            Method isUseUrlSignature = requestMessage.getClass().getMethod("isUseUrlSignature", new Class[0]);
            return Boolean.TRUE.equals(isUseUrlSignature.invoke(requestMessage, new Object[0]));
        } catch (Throwable t) {
            return false;
        }
    }

    private static Map getRequestHeaders(Object requestMessage) throws Exception {
        Method getHeaders = requestMessage.getClass().getMethod("getHeaders", new Class[0]);
        Object headersObj = getHeaders.invoke(requestMessage, new Object[0]);
        if (headersObj instanceof Map) {
            return (Map) headersObj;
        }
        return null;
    }

    private static void clearSignatureHeaders(Object requestMessage) throws Exception {
        Map headers = getRequestHeaders(requestMessage);
        if (headers == null) {
            return;
        }
        for (Iterator it = headers.keySet().iterator(); it.hasNext();) {
            Object keyObj = it.next();
            if (!(keyObj instanceof String)) {
                continue;
            }
            String key = (String) keyObj;
            if ("Date".equalsIgnoreCase(key)
                    || "x-oss-date".equalsIgnoreCase(key)
                    || "Authorization".equalsIgnoreCase(key)
                    || "x-oss-content-sha256".equalsIgnoreCase(key)) {
                it.remove();
            }
        }
    }

    private static void removeNonCanonicalDateHeaders(Object requestMessage) throws Exception {
        Map headers = getRequestHeaders(requestMessage);
        if (headers == null) {
            return;
        }
        for (Iterator it = headers.keySet().iterator(); it.hasNext();) {
            Object keyObj = it.next();
            if (!(keyObj instanceof String)) {
                continue;
            }
            String key = (String) keyObj;
            if ("Date".equalsIgnoreCase(key) && !"Date".equals(key)) {
                it.remove();
            }
        }
    }

    private static void setCanonicalRfc822DateHeader(Object requestMessage, long millis) throws Exception {
        Map headers = getRequestHeaders(requestMessage);
        if (headers == null) {
            return;
        }
        setCanonicalRfc822DateHeader(headers, millis);
    }

    private static void setCanonicalRfc822DateHeader(Map headers, long millis) {
        if (headers == null) {
            return;
        }
        for (Iterator it = headers.keySet().iterator(); it.hasNext();) {
            Object keyObj = it.next();
            if (keyObj instanceof String && "Date".equalsIgnoreCase((String) keyObj)) {
                it.remove();
            }
        }
        headers.put("Date", formatRfc822Date(millis));
    }

    private static boolean hasAnyDateHeader(Object requestMessage) throws Exception {
        Map headers = getRequestHeaders(requestMessage);
        return hasHeaderIgnoreCase(headers, "Date") || hasHeaderIgnoreCase(headers, "x-oss-date");
    }

    private static boolean hasHeaderIgnoreCase(Map headers, String name) {
        if (headers == null || name == null) {
            return false;
        }
        for (Iterator it = headers.keySet().iterator(); it.hasNext();) {
            Object keyObj = it.next();
            if (keyObj instanceof String && name.equalsIgnoreCase((String) keyObj)) {
                Object val = headers.get(keyObj);
                if (val instanceof String && ((String) val).trim().length() > 0) {
                    return true;
                }
            }
        }
        return false;
    }

    private static String getHeaderIgnoreCase(Map headers, String name) {
        if (headers == null || name == null) {
            return null;
        }
        for (Iterator it = headers.entrySet().iterator(); it.hasNext();) {
            Map.Entry entry = (Map.Entry) it.next();
            Object keyObj = entry.getKey();
            if (keyObj instanceof String && name.equalsIgnoreCase((String) keyObj)) {
                Object val = entry.getValue();
                if (val instanceof String) {
                    return (String) val;
                }
            }
        }
        return null;
    }

    private static boolean applyPreSyncTickOffset(Object serviceClient, Object executionContext,
                                                  long serverTimeMillis, long tickOffset) {
        boolean appliedConfig = false;
        boolean appliedSigner = false;

        if (serviceClient != null) {
            try {
                appliedConfig = setConfigServerTimeMillis(serviceClient, serverTimeMillis);
            } catch (Throwable t) {
                AgentLog.warn("failed to apply OSS pre-sync tickOffset to client config", t);
            }
        }

        if (executionContext != null) {
            try {
                appliedSigner = syncSignerTickOffset(executionContext, tickOffset);
            } catch (Throwable t) {
                AgentLog.debug("failed to sync signer tickOffset during OSS pre-sync: " + t.toString());
            }
        }

        return appliedConfig || appliedSigner;
    }

    private static void invokeSigner(Object signer, Object requestMessage) throws Exception {
        Method sign = getCachedSignMethod(signer.getClass());
        if (sign == null) {
            throw new NoSuchMethodException("sign(RequestMessage) not found on " + signer.getClass().getName());
        }
        sign.invoke(signer, new Object[] { requestMessage });
    }

    private static long getConfigTickOffsetSafe(Object serviceClient) {
        if (serviceClient == null) {
            return 0L;
        }
        try {
            return getConfigTickOffset(serviceClient);
        } catch (Throwable t) {
            AgentLog.debug("unable to read client config tickOffset: " + t.toString());
            return 0L;
        }
    }

    private static Object getClientConfig(Object serviceClient) throws Exception {
        try {
            Method getter = serviceClient.getClass().getMethod("getClientConfiguration", new Class[0]);
            return getter.invoke(serviceClient, new Object[0]);
        } catch (NoSuchMethodException e) {
            Field f = findField(serviceClient.getClass(), "config");
            if (f == null) {
                throw e;
            }
            f.setAccessible(true);
            return f.get(serviceClient);
        }
    }

    private static long getConfigTickOffset(Object serviceClient) throws Exception {
        Object config = getClientConfig(serviceClient);
        if (config == null) {
            return 0L;
        }
        Method getTickOffset;
        try {
            getTickOffset = config.getClass().getMethod("getTickOffset", new Class[0]);
        } catch (NoSuchMethodException e) {
            return 0L;
        }
        Object val = getTickOffset.invoke(config, new Object[0]);
        if (val instanceof Long) {
            return ((Long) val).longValue();
        }
        return 0L;
    }

    private static boolean setConfigServerTimeMillis(Object serviceClient, long serverTimeMillis) throws Exception {
        Object config = getClientConfig(serviceClient);
        if (config == null) {
            return false;
        }
        Method setter;
        try {
            setter = config.getClass().getMethod("setTickOffset", new Class[] { Long.TYPE });
        } catch (NoSuchMethodException e) {
            return false;
        }
        suppressSdkTickOffsetHook.set(Boolean.TRUE);
        try {
            setter.invoke(config, new Object[] { new Long(serverTimeMillis) });
            return true;
        } finally {
            suppressSdkTickOffsetHook.remove();
        }
    }

    private static boolean executionContextHasSignerParams(Object executionContext) throws Exception {
        Method getSigner = executionContext.getClass().getMethod("getSigner", new Class[0]);
        Object signer = getSigner.invoke(executionContext, new Object[0]);
        if (signer != null) {
            return hasSignerParamsObject(signer);
        }

        Method getSignerHandlers = executionContext.getClass().getMethod("getSignerHandlers", new Class[0]);
        Object handlersObj = getSignerHandlers.invoke(executionContext, new Object[0]);
        if (handlersObj instanceof List) {
            List handlers = (List) handlersObj;
            for (Iterator it = handlers.iterator(); it.hasNext();) {
                Object handler = it.next();
                if (handler != null && hasSignerParamsObject(handler)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean hasSignerParamsObject(Object signer) throws Exception {
        Class signerClass = signer.getClass();
        if (unsupportedSignerParamsClasses.contains(signerClass)) {
            return false;
        }
        Field signerParamsField = getCachedSignerParamsField(signerClass);
        if (signerParamsField == null) {
            unsupportedSignerParamsClasses.add(signerClass);
            return false;
        }
        signerParamsField.setAccessible(true);
        return signerParamsField.get(signer) != null;
    }

    private static boolean syncSignerTickOffsetOnPrepare(Object executionContext, long currentOffset,
                                                         boolean forceSync) throws Exception {
        boolean primaryPresent = false;
        boolean primarySynced = false;
        boolean anyHandlerSynced = false;

        Method getSigner = executionContext.getClass().getMethod("getSigner", new Class[0]);
        Object signer = getSigner.invoke(executionContext, new Object[0]);
        if (signer != null) {
            primaryPresent = true;
            primarySynced = syncSingleSignerTickOffsetIfNeeded(signer, currentOffset, forceSync);
        }

        Method getSignerHandlers = executionContext.getClass().getMethod("getSignerHandlers", new Class[0]);
        Object handlersObj = getSignerHandlers.invoke(executionContext, new Object[0]);
        if (handlersObj instanceof List) {
            List handlers = (List) handlersObj;
            for (Iterator it = handlers.iterator(); it.hasNext();) {
                Object handler = it.next();
                if (handler != null && syncSingleSignerTickOffsetIfNeeded(handler, currentOffset, forceSync)) {
                    anyHandlerSynced = true;
                }
            }
        }
        return primaryPresent ? primarySynced : anyHandlerSynced;
    }

    private static boolean syncSignerTickOffset(Object executionContext, long currentOffset) throws Exception {
        return syncSignerTickOffsetOnPrepare(executionContext, currentOffset, true);
    }

    private static boolean syncSingleSignerTickOffsetIfNeeded(Object signer, long currentOffset,
                                                              boolean forceSync) throws Exception {
        Class signerClass = signer.getClass();
        if (unsupportedSignerParamsClasses.contains(signerClass)) {
            return false;
        }
        Field signerParamsField = getCachedSignerParamsField(signerClass);
        if (signerParamsField == null) {
            unsupportedSignerParamsClasses.add(signerClass);
            return false;
        }
        signerParamsField.setAccessible(true);
        Object signerParams = signerParamsField.get(signer);
        if (signerParams == null) {
            return false;
        }
        if (!forceSync) {
            Long existingOffset = readSignerParamsTickOffset(signerParams);
            if (existingOffset != null
                    && Math.abs(existingOffset.longValue() - currentOffset) < SIGNER_DRIFT_RESYNC_THRESHOLD_MS) {
                return true;
            }
        }
        Method setTickOffset = getCachedSignerParamsSetTickOffsetMethod(signerParams.getClass());
        setTickOffset.invoke(signerParams, new Object[] { new Long(currentOffset) });
        AgentLog.debug("synced signerParams.tickOffset=" + currentOffset + "ms for " + signer.getClass().getName());
        return true;
    }

    private static Long readSignerParamsTickOffset(Object signerParams) {
        try {
            Method getter = getCachedSignerParamsGetTickOffsetMethod(signerParams.getClass());
            if (getter != null) {
                Object v = getter.invoke(signerParams, new Object[0]);
                if (v instanceof Long) {
                    return (Long) v;
                }
            }
            Field f = getCachedSignerParamsTickOffsetField(signerParams.getClass());
            if (f != null) {
                f.setAccessible(true);
                Object v = f.get(signerParams);
                if (v instanceof Long) {
                    return (Long) v;
                }
            }
        } catch (Throwable ignore) {
        }
        return null;
    }

    private static long extractServerTimeMillis(Object exception, Object responseMessage) {
        if (exception != null) {
            // 1. Try ServiceException.getErrorFields().get("ServerTime") (OSS SDK 3.18.3+)
            try {
                Method getErrorFields = exception.getClass().getMethod("getErrorFields", new Class[0]);
                Object fieldsObj = getErrorFields.invoke(exception, new Object[0]);
                if (fieldsObj instanceof Map) {
                    Object serverTimeObj = ((Map) fieldsObj).get("ServerTime");
                    if (serverTimeObj instanceof String) {
                        long parsed = parseIso8601DateMillis((String) serverTimeObj);
                        if (parsed > 0L) {
                            return parsed;
                        }
                    }
                }
            } catch (Throwable ignore) {
            }

            // 2. Try parsing <ServerTime>...</ServerTime> from getRawResponseError() (all 2.x/3.x SDKs)
            try {
                Method getRawResponseError = exception.getClass().getMethod("getRawResponseError", new Class[0]);
                Object rawObj = getRawResponseError.invoke(exception, new Object[0]);
                if (rawObj instanceof String) {
                    String serverTimeStr = extractXmlTagValue((String) rawObj, "ServerTime");
                    long parsed = parseIso8601DateMillis(serverTimeStr);
                    if (parsed > 0L) {
                        return parsed;
                    }
                }
            } catch (Throwable ignore) {
            }
        }

        // 3. Fallback to HTTP Date header on ResponseMessage (all 2.x/3.x SDKs)
        if (responseMessage != null) {
            try {
                Method getHeaders = responseMessage.getClass().getMethod("getHeaders", new Class[0]);
                Object headersObj = getHeaders.invoke(responseMessage, new Object[0]);
                if (headersObj instanceof Map) {
                    String dateHeader = getHeaderIgnoreCase((Map) headersObj, "Date");
                    long parsed = parseRfc822DateMillis(dateHeader);
                    if (parsed > 0L) {
                        return parsed;
                    }
                }
            } catch (Throwable ignore) {
            }
        }

        return -1L;
    }

    private static String extractXmlTagValue(String xml, String tag) {
        if (xml == null || tag == null) {
            return null;
        }
        String open = "<" + tag + ">";
        String close = "</" + tag + ">";
        int start = xml.indexOf(open);
        if (start < 0) {
            return null;
        }
        int valueStart = start + open.length();
        int end = xml.indexOf(close, valueStart);
        if (end < 0) {
            return null;
        }
        return xml.substring(valueStart, end).trim();
    }

    private static long parseIso8601DateMillis(String text) {
        if (text == null) {
            return -1L;
        }
        String trimmed = text.trim();
        if (trimmed.length() == 0) {
            return -1L;
        }
        String[] patterns = new String[] {
                "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'",
                "yyyy-MM-dd'T'HH:mm:ss'Z'"
        };
        int i;
        for (i = 0; i < patterns.length; i++) {
            try {
                SimpleDateFormat df = new SimpleDateFormat(patterns[i], Locale.US);
                df.setTimeZone(new SimpleTimeZone(0, "GMT"));
                Date d = df.parse(trimmed);
                if (d != null) {
                    return d.getTime();
                }
            } catch (Throwable ignore) {
            }
        }
        return -1L;
    }

    private static long parseRfc822DateMillis(String text) {
        if (text == null) {
            return -1L;
        }
        String trimmed = text.trim();
        if (trimmed.length() == 0) {
            return -1L;
        }
        try {
            SimpleDateFormat df = new SimpleDateFormat("EEE, dd MMM yyyy HH:mm:ss z", Locale.US);
            df.setTimeZone(new SimpleTimeZone(0, "GMT"));
            Date d = df.parse(trimmed);
            if (d != null) {
                return d.getTime();
            }
        } catch (Throwable ignore) {
        }
        return -1L;
    }

    private static String formatRfc822Date(long millis) {
        SimpleDateFormat df = new SimpleDateFormat("EEE, dd MMM yyyy HH:mm:ss z", Locale.US);
        df.setTimeZone(new SimpleTimeZone(0, "GMT"));
        return df.format(new Date(millis));
    }

    private static Field findField(Class clazz, String name) {
        Class c = clazz;
        while (c != null) {
            try {
                return c.getDeclaredField(name);
            } catch (NoSuchFieldException e) {
                c = c.getSuperclass();
            }
        }
        return null;
    }

    private static Method getCachedSignMethod(Class clazz) {
        if (signMethodCache.containsKey(clazz)) {
            Object cached = signMethodCache.get(clazz);
            return cached == NULL_REFLECTION ? null : (Method) cached;
        }
        Method m = findSignMethod(clazz);
        signMethodCache.put(clazz, m == null ? NULL_REFLECTION : m);
        return m;
    }

    private static Field getCachedSignerParamsField(Class clazz) {
        if (signerParamsFieldCache.containsKey(clazz)) {
            Object cached = signerParamsFieldCache.get(clazz);
            return cached == NULL_REFLECTION ? null : (Field) cached;
        }
        Field f = findField(clazz, "signerParams");
        signerParamsFieldCache.put(clazz, f == null ? NULL_REFLECTION : f);
        return f;
    }

    private static Method getCachedSignerParamsSetTickOffsetMethod(Class clazz) throws Exception {
        if (signerParamsSetTickOffsetMethodCache.containsKey(clazz)) {
            return (Method) signerParamsSetTickOffsetMethodCache.get(clazz);
        }
        Method m = clazz.getMethod("setTickOffset", new Class[] { Long.TYPE });
        signerParamsSetTickOffsetMethodCache.put(clazz, m);
        return m;
    }

    private static Method getCachedSignerParamsGetTickOffsetMethod(Class clazz) {
        if (signerParamsGetTickOffsetMethodCache.containsKey(clazz)) {
            Object cached = signerParamsGetTickOffsetMethodCache.get(clazz);
            return cached == NULL_REFLECTION ? null : (Method) cached;
        }
        Method m = null;
        try {
            m = clazz.getMethod("getTickOffset", new Class[0]);
        } catch (NoSuchMethodException ignore) {
        }
        signerParamsGetTickOffsetMethodCache.put(clazz, m == null ? NULL_REFLECTION : m);
        return m;
    }

    private static Field getCachedSignerParamsTickOffsetField(Class clazz) {
        if (signerParamsTickOffsetFieldCache.containsKey(clazz)) {
            Object cached = signerParamsTickOffsetFieldCache.get(clazz);
            return cached == NULL_REFLECTION ? null : (Field) cached;
        }
        Field f = findField(clazz, "tickOffset");
        signerParamsTickOffsetFieldCache.put(clazz, f == null ? NULL_REFLECTION : f);
        return f;
    }

    private static Method findSignMethod(Class clazz) {
        Method[] methods = clazz.getMethods();
        int i;
        for (i = 0; i < methods.length; i++) {
            Method m = methods[i];
            if (!"sign".equals(m.getName())) {
                continue;
            }
            Class[] pts = m.getParameterTypes();
            if (pts != null && pts.length == 1) {
                return m;
            }
        }
        return null;
    }

    private static URI getRequestEndpoint(Object requestMessage) throws Exception {
        Method getEndpoint = requestMessage.getClass().getMethod("getEndpoint", new Class[0]);
        Object v = getEndpoint.invoke(requestMessage, new Object[0]);
        if (v instanceof URI) {
            return (URI) v;
        }
        return null;
    }

    private static String endpointKey(URI endpoint) {
        if (endpoint == null) {
            return null;
        }
        String scheme = endpoint.getScheme();
        String host = endpoint.getHost();
        int port = endpoint.getPort();
        if (scheme == null || host == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder();
        sb.append(scheme).append("://").append(host);
        if (port >= 0) {
            sb.append(':').append(port);
        }
        return sb.toString();
    }

    private static boolean isPreSyncInsecureHttpsUsed(URI endpoint, OssEndpointTimeSync.SyncResult result) {
        if (result != null && result.isSuccess()) {
            return result.isInsecureHttpsUsed();
        }
        if (endpoint == null) {
            return false;
        }
        return "https".equalsIgnoreCase(endpoint.getScheme());
    }

    private static void logPreSyncFailure(String endpointKey, String reason, boolean insecureHttps) {
        String msg = "OSS endpoint pre-sync failed: " + endpointKey + " (" + reason + ", insecureHttps="
                + insecureHttps + ")";
        AgentLog.warn(msg);
    }

    private static String formatUtcTime(long millis) {
        try {
            SimpleDateFormat f = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'");
            f.setTimeZone(TimeZone.getTimeZone("UTC"));
            return f.format(new Date(millis));
        } catch (Throwable t) {
            return String.valueOf(millis);
        }
    }
}
