package com.gamesofts.osstimeagent.bridge;

import com.gamesofts.osstimeagent.instrument.OssSdkTransformer;
import com.gamesofts.osstimeagent.instrument.asm.OssAsmPatcher;
import com.gamesofts.osstimeagent.time.OssEndpointTimeSync;
import com.gamesofts.osstimeagent.time.RealTimeClock;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.SimpleTimeZone;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

public class CreateSymlinkEndToEndTest {
    private static final long TWO_HOURS_MS = 2L * 60L * 60L * 1000L;

    @Before
    public void setUp() {
        OssTimeBridge.resetPreSyncStateForTest();
        OssTimeBridge.installClock(new RealTimeClock());
        OssTimeBridge.installEndpointTimeSyncerForTest(new OssTimeBridge.EndpointTimeSyncer() {
            public OssEndpointTimeSync.SyncResult sync(URI endpoint, RealTimeClock clock) throws Exception {
                return new OssEndpointTimeSync().sync(endpoint, clock);
            }
        });
    }

    @After
    public void tearDown() {
        OssTimeBridge.resetPreSyncStateForTest();
        OssTimeBridge.installClock(new RealTimeClock());
    }

    @Test
    public void testCreateSymlinkWithPreSyncSuccessAcrossSdkVersions() throws Exception {
        MockOssServer server = new MockOssServer(TWO_HOURS_MS, true);
        server.start();
        try {
            invokePatchedCreateSymlink(server.endpoint(), "test-bucket", "link-presync", "dir/target.txt", false, false);
            Assert.assertEquals("createSymlink should succeed on first PUT after pre-sync", 1, server.putCount.get());
            Assert.assertEquals("no invalid-date errors expected", 0, server.invalidDateCount.get());
            Assert.assertEquals("no skewed errors expected after pre-sync", 0, server.skewedCount.get());
        } finally {
            server.close();
        }
    }

    @Test
    public void testCreateSymlinkWithPreSyncFailureRetriesWithValidDateAcrossSdkVersions() throws Exception {
        MockOssServer server = new MockOssServer(TWO_HOURS_MS, false);
        server.start();
        try {
            invokePatchedCreateSymlink(server.endpoint(), "test-bucket", "link-retry", "dir/target2.txt", false, false);
            Assert.assertEquals("expected initial skewed PUT plus one retried PUT", 2, server.putCount.get());
            Assert.assertEquals("first PUT should trigger RequestTimeTooSkewed", 1, server.skewedCount.get());
            Assert.assertEquals("retry must include a valid Date header (not AccessDenied)", 0, server.invalidDateCount.get());
        } finally {
            server.close();
        }
    }

    @Test
    public void testCreateSymlinkWithStaleLowercaseDateInMetadata() throws Exception {
        MockOssServer server = new MockOssServer(-TWO_HOURS_MS, true);
        server.start();
        try {
            invokePatchedCreateSymlink(server.endpoint(), "test-bucket", "link-meta", "dir/target3.txt", true, false);
            Assert.assertEquals(1, server.putCount.get());
            Assert.assertEquals(0, server.invalidDateCount.get());
            Assert.assertEquals(0, server.skewedCount.get());
        } finally {
            server.close();
        }
    }

    @Test
    public void testCreateSymlinkAfterStaleConfigTickOffsetUsesDynamicClockAcrossSdkVersions() throws Exception {
        MockOssServer server = new MockOssServer(TWO_HOURS_MS, true);
        server.start();
        try {
            invokePatchedCreateSymlink(server.endpoint(), "test-bucket", "link-drift", "dir/target4.txt", false, true);
            Assert.assertEquals("both initial and post-drift createSymlink should succeed without retry", 2, server.putCount.get());
            Assert.assertEquals(0, server.invalidDateCount.get());
            Assert.assertEquals(0, server.skewedCount.get());
        } finally {
            server.close();
        }
    }

    private static void invokePatchedCreateSymlink(String endpoint, String bucket, String symlink, String target,
                                                   boolean injectLowercaseDateInMetadata,
                                                   boolean testSecondCallWithCorruptedConfigOffset) throws Exception {
        PatchedOssClassLoader loader = new PatchedOssClassLoader(CreateSymlinkEndToEndTest.class.getClassLoader());

        Class confClass = loader.loadClass("com.aliyun.oss.ClientConfiguration");
        Object conf = confClass.newInstance();
        Method setSld = confClass.getMethod("setSLDEnabled", new Class[] { Boolean.TYPE });
        setSld.invoke(conf, new Object[] { Boolean.TRUE });
        Method setMaxRetry = confClass.getMethod("setMaxErrorRetry", new Class[] { Integer.TYPE });
        setMaxRetry.invoke(conf, new Object[] { Integer.valueOf(2) });

        Class credsProviderClass = loader.loadClass("com.aliyun.oss.common.auth.DefaultCredentialProvider");
        Constructor credsCtor = credsProviderClass.getConstructor(new Class[] { String.class, String.class });
        Object credsProvider = credsCtor.newInstance(new Object[] { "test-ak", "test-sk" });

        Class credsProviderIface = loader.loadClass("com.aliyun.oss.common.auth.CredentialsProvider");
        Class ossClientClass = loader.loadClass("com.aliyun.oss.OSSClient");
        Constructor clientCtor = ossClientClass.getConstructor(
                new Class[] { String.class, credsProviderIface, confClass });
        Object client = clientCtor.newInstance(new Object[] { endpoint, credsProvider, conf });

        try {
            Class reqClass = loader.loadClass("com.aliyun.oss.model.CreateSymlinkRequest");
            Constructor reqCtor = reqClass.getConstructor(new Class[] { String.class, String.class, String.class });
            Object req = reqCtor.newInstance(new Object[] { bucket, symlink, target });

            if (injectLowercaseDateInMetadata) {
                Class metaClass = loader.loadClass("com.aliyun.oss.model.ObjectMetadata");
                Object meta = metaClass.newInstance();
                Method setHeader = metaClass.getMethod("setHeader", new Class[] { String.class, Object.class });
                setHeader.invoke(meta, new Object[] { "date", "invalid-date-value" });
                Method setMeta = reqClass.getMethod("setMetadata", new Class[] { metaClass });
                setMeta.invoke(req, new Object[] { meta });
            }

            Method createSymlink = ossClientClass.getMethod("createSymlink", new Class[] { reqClass });
            createSymlink.invoke(client, new Object[] { req });

            if (testSecondCallWithCorruptedConfigOffset) {
                // Simulate stale ClientConfiguration.tickOffset after OS wall clock is manually shifted.
                Field tickOffsetField = confClass.getDeclaredField("tickOffset");
                tickOffsetField.setAccessible(true);
                tickOffsetField.setLong(conf, -24L * 60L * 60L * 1000L);

                Object req2 = reqCtor.newInstance(new Object[] { bucket, symlink + "-2", target });
                createSymlink.invoke(client, new Object[] { req2 });
            }
        } finally {
            Method shutdown = ossClientClass.getMethod("shutdown", new Class[0]);
            shutdown.invoke(client, new Object[0]);
        }
    }

    public static Object parseErrorResultForTestFallback(Object parser, Object responseMessage) throws Exception {
        Field modelClassField = parser.getClass().getDeclaredField("modelClass");
        modelClassField.setAccessible(true);
        Class modelClass = (Class) modelClassField.get(parser);

        Method getErrorStr = responseMessage.getClass().getMethod("getErrorResponseAsString", new Class[0]);
        String xml = (String) getErrorStr.invoke(responseMessage, new Object[0]);

        Object result = modelClass.newInstance();
        setPublicField(result, "Code", extractTag(xml, "Code"));
        setPublicField(result, "Message", extractTag(xml, "Message"));
        setPublicField(result, "RequestId", extractTag(xml, "RequestId"));
        setPublicField(result, "HostId", extractTag(xml, "HostId"));
        return result;
    }

    private static void setPublicField(Object target, String name, String value) {
        if (value == null) {
            return;
        }
        try {
            Field f = target.getClass().getField(name);
            f.set(target, value);
        } catch (Throwable ignore) {
        }
    }

    private static String extractTag(String xml, String tag) {
        if (xml == null) {
            return null;
        }
        String open = "<" + tag + ">";
        String close = "</" + tag + ">";
        int s = xml.indexOf(open);
        if (s < 0) {
            return null;
        }
        int vs = s + open.length();
        int e = xml.indexOf(close, vs);
        if (e < 0) {
            return null;
        }
        return xml.substring(vs, e).trim();
    }

    private static boolean isJaxbRuntimeAvailable() {
        try {
            Class ctxClass = Class.forName("javax.xml.bind.JAXBContext");
            Method newInst = ctxClass.getMethod("newInstance", new Class[] { Class[].class });
            newInst.invoke(null, new Object[] { new Class[] { Object.class } });
            return true;
        } catch (Throwable t) {
            return false;
        }
    }

    private static byte[] patchJaxbResponseParserForJdk11Plus(byte[] original) {
        ClassReader reader = new ClassReader(original);
        ClassWriter writer = new ClassWriter(reader, ClassWriter.COMPUTE_MAXS);
        ClassVisitor visitor = new ClassVisitor(Opcodes.ASM5, writer) {
            public MethodVisitor visitMethod(int access, String name, String desc, String signature, String[] exceptions) {
                MethodVisitor mv = super.visitMethod(access, name, desc, signature, exceptions);
                if ("parse".equals(name) && "(Lcom/aliyun/oss/common/comm/ResponseMessage;)Ljava/lang/Object;".equals(desc)) {
                    return new MethodVisitor(Opcodes.ASM5, mv) {
                        public void visitCode() {
                            super.visitCode();
                            super.visitVarInsn(Opcodes.ALOAD, 0);
                            super.visitVarInsn(Opcodes.ALOAD, 1);
                            super.visitMethodInsn(Opcodes.INVOKESTATIC,
                                    "com/gamesofts/osstimeagent/bridge/CreateSymlinkEndToEndTest",
                                    "parseErrorResultForTestFallback",
                                    "(Ljava/lang/Object;Ljava/lang/Object;)Ljava/lang/Object;", false);
                            super.visitInsn(Opcodes.ARETURN);
                        }
                    };
                }
                return mv;
            }
        };
        reader.accept(visitor, 0);
        return writer.toByteArray();
    }

    private static final class PatchedOssClassLoader extends ClassLoader {
        private final Set targetClassNames;
        private final boolean jaxbAvailable;

        PatchedOssClassLoader(ClassLoader parent) {
            super(parent);
            this.targetClassNames = new OssSdkTransformer().getTargetClassNames();
            this.jaxbAvailable = isJaxbRuntimeAvailable();
        }

        protected synchronized Class loadClass(String name, boolean resolve) throws ClassNotFoundException {
            Class loaded = findLoadedClass(name);
            if (loaded != null) {
                return loaded;
            }
            if (name != null && name.startsWith("com.aliyun.oss.")) {
                Class c = definePatchedOrRaw(name);
                if (resolve) {
                    resolveClass(c);
                }
                return c;
            }
            return super.loadClass(name, resolve);
        }

        private Class definePatchedOrRaw(String name) throws ClassNotFoundException {
            String internalName = name.replace('.', '/');
            String resource = internalName + ".class";
            InputStream in = getParent().getResourceAsStream(resource);
            if (in == null) {
                throw new ClassNotFoundException(name);
            }
            try {
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                byte[] buf = new byte[4096];
                for (;;) {
                    int n = in.read(buf);
                    if (n < 0) {
                        break;
                    }
                    out.write(buf, 0, n);
                }
                byte[] bytes = out.toByteArray();
                if (targetClassNames.contains(internalName)) {
                    OssAsmPatcher.PatchStats stats = new OssAsmPatcher.PatchStats();
                    byte[] patched = OssAsmPatcher.patch(internalName, bytes, stats);
                    if (patched != null) {
                        bytes = patched;
                    }
                } else if (!jaxbAvailable && "com/aliyun/oss/common/parser/JAXBResponseParser".equals(internalName)) {
                    bytes = patchJaxbResponseParserForJdk11Plus(bytes);
                }
                return defineClass(name, bytes, 0, bytes.length);
            } catch (Exception e) {
                throw new ClassNotFoundException(name, e);
            } finally {
                try {
                    in.close();
                } catch (Exception ignore) {
                }
            }
        }
    }

    private static final class MockOssServer {
        private static final long MAX_ALLOWED_SKEW_MS = 15L * 60L * 1000L;
        private final long clockOffsetMillis;
        private final boolean returnDateOnPreSync;
        private final CountDownLatch ready = new CountDownLatch(1);
        final AtomicInteger putCount = new AtomicInteger();
        final AtomicInteger skewedCount = new AtomicInteger();
        final AtomicInteger invalidDateCount = new AtomicInteger();
        private ServerSocket serverSocket;
        private Thread thread;
        private volatile boolean closed;

        MockOssServer(long clockOffsetMillis, boolean returnDateOnPreSync) {
            this.clockOffsetMillis = clockOffsetMillis;
            this.returnDateOnPreSync = returnDateOnPreSync;
        }

        void start() throws Exception {
            serverSocket = new ServerSocket(0);
            thread = new Thread(new Runnable() {
                public void run() {
                    ready.countDown();
                    while (!closed) {
                        Socket socket = null;
                        try {
                            socket = serverSocket.accept();
                            handle(socket);
                        } catch (Throwable ignore) {
                            if (closed) {
                                return;
                            }
                        } finally {
                            if (socket != null) {
                                try {
                                    socket.close();
                                } catch (Throwable ignore) {
                                }
                            }
                        }
                    }
                }
            }, "mock-oss-symlink-server");
            thread.setDaemon(true);
            thread.start();
            ready.await();
        }

        String endpoint() {
            return "http://127.0.0.1:" + serverSocket.getLocalPort();
        }

        void close() throws Exception {
            closed = true;
            if (serverSocket != null) {
                serverSocket.close();
            }
            if (thread != null) {
                thread.join(1000L);
            }
        }

        private void handle(Socket socket) throws Exception {
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), "ISO-8859-1"));
            String requestLine = in.readLine();
            if (requestLine == null) {
                return;
            }
            String[] parts = requestLine.split(" ");
            String method = parts.length > 0 ? parts[0] : "";
            Map headers = new LinkedHashMap();
            List rawDateHeaders = new ArrayList();
            for (;;) {
                String line = in.readLine();
                if (line == null || line.length() == 0) {
                    break;
                }
                int colon = line.indexOf(':');
                if (colon > 0) {
                    String k = line.substring(0, colon).trim();
                    String v = line.substring(colon + 1).trim();
                    headers.put(k.toLowerCase(Locale.US), v);
                    if ("date".equalsIgnoreCase(k)) {
                        rawDateHeaders.add(v);
                    }
                }
            }

            long serverNow = System.currentTimeMillis() + clockOffsetMillis;
            OutputStream out = socket.getOutputStream();

            if ("HEAD".equals(method) || "GET".equals(method)) {
                if (returnDateOnPreSync) {
                    writeResponse(out, 403, "Forbidden", formatRfc822(serverNow), "");
                } else {
                    writeResponse(out, 404, "Not Found", null, "");
                }
                return;
            }

            if ("PUT".equals(method)) {
                putCount.incrementAndGet();
                String auth = (String) headers.get("authorization");
                String dateHeader = (String) headers.get("date");
                String ossDateHeader = (String) headers.get("x-oss-date");

                if (auth == null || auth.length() == 0) {
                    writeXmlError(out, 403, "AccessDenied", "Missing Authorization", serverNow, false);
                    return;
                }

                // Reject duplicate Date headers or missing/unparseable Date headers just like OSS
                long reqMillis = -1L;
                if (rawDateHeaders.size() > 1) {
                    invalidDateCount.incrementAndGet();
                    writeXmlError(out, 403, "AccessDenied", "OSS authentication requires a valid Date.", serverNow, false);
                    return;
                }
                if (ossDateHeader != null && ossDateHeader.length() > 0) {
                    reqMillis = parseIso8601Basic(ossDateHeader);
                } else if (dateHeader != null && dateHeader.length() > 0) {
                    reqMillis = parseRfc822(dateHeader);
                }

                if (reqMillis <= 0L) {
                    invalidDateCount.incrementAndGet();
                    writeXmlError(out, 403, "AccessDenied", "OSS authentication requires a valid Date.", serverNow, false);
                    return;
                }

                if (Math.abs(reqMillis - serverNow) > MAX_ALLOWED_SKEW_MS) {
                    skewedCount.incrementAndGet();
                    writeXmlError(out, 403, "RequestTimeTooSkewed",
                            "The difference between the request time and the current time is too large.",
                            serverNow, true);
                    return;
                }

                String symlinkTarget = (String) headers.get("x-oss-symlink-target");
                if (symlinkTarget == null || symlinkTarget.length() == 0) {
                    writeXmlError(out, 400, "InvalidArgument", "Missing x-oss-symlink-target", serverNow, false);
                    return;
                }

                writeResponse(out, 200, "OK", formatRfc822(serverNow), "");
                return;
            }

            writeResponse(out, 405, "Method Not Allowed", formatRfc822(serverNow), "");
        }

        private static void writeXmlError(OutputStream out, int status, String code, String message,
                                          long serverNow, boolean includeServerTime) throws Exception {
            StringBuilder xml = new StringBuilder();
            xml.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
            xml.append("<Error>\n");
            xml.append("  <Code>").append(code).append("</Code>\n");
            xml.append("  <Message>").append(message).append("</Message>\n");
            xml.append("  <RequestId>mock-req-id</RequestId>\n");
            xml.append("  <HostId>127.0.0.1</HostId>\n");
            if (includeServerTime) {
                xml.append("  <ServerTime>").append(formatIso8601(serverNow)).append("</ServerTime>\n");
            }
            xml.append("</Error>\n");
            writeResponse(out, status, "Forbidden", formatRfc822(serverNow), xml.toString());
        }

        private static void writeResponse(OutputStream out, int status, String reason,
                                          String dateHeader, String body) throws Exception {
            byte[] bodyBytes = body == null ? new byte[0] : body.getBytes("UTF-8");
            StringBuilder sb = new StringBuilder();
            sb.append("HTTP/1.1 ").append(status).append(' ').append(reason).append("\r\n");
            if (dateHeader != null) {
                sb.append("Date: ").append(dateHeader).append("\r\n");
            }
            sb.append("x-oss-request-id: mock-req-id\r\n");
            if (bodyBytes.length > 0) {
                sb.append("Content-Type: application/xml\r\n");
            }
            sb.append("Content-Length: ").append(bodyBytes.length).append("\r\n");
            sb.append("Connection: close\r\n");
            sb.append("\r\n");
            out.write(sb.toString().getBytes("ISO-8859-1"));
            if (bodyBytes.length > 0) {
                out.write(bodyBytes);
            }
            out.flush();
        }

        private static String formatRfc822(long millis) {
            SimpleDateFormat df = new SimpleDateFormat("EEE, dd MMM yyyy HH:mm:ss z", Locale.US);
            df.setTimeZone(new SimpleTimeZone(0, "GMT"));
            return df.format(new Date(millis));
        }

        private static String formatIso8601(long millis) {
            SimpleDateFormat df = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", Locale.US);
            df.setTimeZone(new SimpleTimeZone(0, "GMT"));
            return df.format(new Date(millis));
        }

        private static long parseRfc822(String value) {
            try {
                SimpleDateFormat df = new SimpleDateFormat("EEE, dd MMM yyyy HH:mm:ss z", Locale.US);
                df.setTimeZone(new SimpleTimeZone(0, "GMT"));
                Date d = df.parse(value);
                return d == null ? -1L : d.getTime();
            } catch (Exception e) {
                return -1L;
            }
        }

        private static long parseIso8601Basic(String value) {
            try {
                SimpleDateFormat df = new SimpleDateFormat("yyyyMMdd'T'HHmmss'Z'", Locale.US);
                df.setTimeZone(new SimpleTimeZone(0, "GMT"));
                Date d = df.parse(value);
                return d == null ? -1L : d.getTime();
            } catch (Exception e) {
                return -1L;
            }
        }
    }
}
