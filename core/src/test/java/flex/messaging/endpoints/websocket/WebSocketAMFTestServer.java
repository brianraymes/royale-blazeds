/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package flex.messaging.endpoints.websocket;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.Principal;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.websocket.ClientEndpointConfig;
import jakarta.websocket.CloseReason;
import jakarta.websocket.ContainerProvider;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.MessageHandler;
import jakarta.websocket.Session;

import org.apache.catalina.Context;
import org.apache.catalina.Wrapper;
import org.apache.catalina.authenticator.BasicAuthenticator;
import org.apache.catalina.realm.GenericPrincipal;
import org.apache.catalina.realm.RealmBase;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.util.descriptor.web.LoginConfig;
import org.apache.tomcat.util.descriptor.web.SecurityCollection;
import org.apache.tomcat.util.descriptor.web.SecurityConstraint;
import org.apache.tomcat.websocket.server.WsSci;

import flex.messaging.MessageBroker;
import flex.messaging.MessageBrokerServlet;
import flex.messaging.endpoints.WebSocketAMFEndpoint;
import flex.messaging.io.SerializationContext;
import flex.messaging.io.amf.ActionContext;
import flex.messaging.io.amf.ActionMessage;
import flex.messaging.io.amf.AmfMessageDeserializer;
import flex.messaging.io.amf.AmfMessageSerializer;
import flex.messaging.io.amf.MessageBody;
import flex.messaging.messages.CommandMessage;
import flex.messaging.messages.Message;
import flex.messaging.util.UUIDUtils;

/**
 * An embedded Tomcat running a MessageBrokerServlet with a services-config.xml, for tests that talk to
 * a {@link WebSocketAMFEndpoint} the way a WebSocket AMF channel does.
 * <p>
 * The servlet is mapped to <code>/messagebroker/*</code> under the context <code>/app</code>. Tests
 * sign in over the HTTP AMF endpoint at <code>/messagebroker/amf</code>, which creates the session
 * the WebSockets share. Users added with {@link #addUser} log in to the container with HTTP Basic at
 * <code>/login</code>; the container then knows them for the rest of their session.
 * </p>
 */
public class WebSocketAMFTestServer {

    public static final String CONTEXT_PATH = "/app";

    public static final String LOGIN_PATH = "/login";

    public static final int SESSION_TIMEOUT_MINUTES = 30;

    public static final long TIMEOUT_SECONDS = 10;

    private final Map<String, List<String>> roles = new HashMap<String, List<String>>();

    private final Map<String, String> passwords = new HashMap<String, String>();

    private Path baseDir;

    private Tomcat tomcat;

    private Context context;

    private int port;

    /**
     * Lets a user log in to the container at {@link #LOGIN_PATH}.
     */
    public WebSocketAMFTestServer addUser(String name, String password, String... roles) {
        this.passwords.put(name, password);
        this.roles.put(name, Arrays.asList(roles));
        return this;
    }

    /**
     * Starts the server with a services-config.xml from the classpath.
     *
     * @param servicesConfig The class whose package holds the configuration.
     * @param resource       The configuration's resource name, relative to that package.
     */
    public void start(Class<?> servicesConfig, String resource) throws Exception {
        baseDir = Files.createTempDirectory("websocket-amf-test-server");
        Path docBase = Files.createDirectories(baseDir.resolve("webapp/WEB-INF/flex")).getParent().getParent();

        try (InputStream config = servicesConfig.getResourceAsStream(resource)) {
            assertNotNull("missing " + resource, config);
            Files.copy(config, docBase.resolve("WEB-INF/flex/services-config.xml"), StandardCopyOption.REPLACE_EXISTING);
        }

        tomcat = new Tomcat();
        tomcat.setBaseDir(baseDir.toString());
        tomcat.setPort(0);
        tomcat.getConnector();

        context = tomcat.addContext(CONTEXT_PATH, docBase.toString());
        context.setSessionTimeout(SESSION_TIMEOUT_MINUTES);
        context.addServletContainerInitializer(new WsSci(), null);
        addContainerLogin();

        Wrapper broker = Tomcat.addServlet(context, "MessageBrokerServlet", new MessageBrokerServlet());
        broker.setLoadOnStartup(1);
        context.addServletMappingDecoded("/messagebroker/*", "MessageBrokerServlet");

        tomcat.start();
        port = tomcat.getConnector().getLocalPort();
    }

    public void stop() throws Exception {
        if (tomcat != null) {
            tomcat.stop();
            tomcat.destroy();
        }

        if (baseDir != null)
            deleteRecursively(baseDir.toFile());
    }

    public int getPort() {
        return port;
    }

    public Context getContext() {
        return context;
    }

    public String origin() {
        return "http://localhost:" + port;
    }

    public String url(String path) {
        return "http://localhost:" + port + CONTEXT_PATH + path;
    }

    public HttpClient signIn() throws IOException {
        HttpClient client = new HttpClient(this);
        ActionMessage response = client.post(packet("/1", ping(null)));

        client.dsId = (String) ((Message) data(response)).getHeader(Message.FLEX_CLIENT_ID_HEADER);
        assertNotNull(client.cookie);
        assertNotNull(client.dsId);
        return client;
    }

    public Socket openSocket(String cookie, String origin) throws Exception {
        return Socket.open("ws://localhost:" + port + CONTEXT_PATH + "/messagebroker/websocketamf", cookie, origin);
    }

    /** Waits until the endpoint has noticed every connection close. */
    public void awaitNoConnections(String endpointId) throws InterruptedException {
        WebSocketAMFEndpoint endpoint = (WebSocketAMFEndpoint) MessageBroker.getMessageBroker(null).getEndpoint(endpointId);
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS);

        while (endpoint.getConnectionCount() > 0) {
            assertTrue("the server never noticed the connection close", System.currentTimeMillis() < deadline);
            Thread.sleep(20);
        }
    }

    /** Requires HTTP Basic authentication at the login path, checked against the added users. */
    private void addContainerLogin() {
        context.setRealm(new RealmBase() {
            @Override
            protected String getPassword(String username) {
                return passwords.get(username);
            }

            @Override
            protected Principal getPrincipal(String username) {
                return passwords.containsKey(username) ? new GenericPrincipal(username, roles.get(username)) : null;
            }
        });

        LoginConfig login = new LoginConfig();
        login.setAuthMethod("BASIC");
        context.setLoginConfig(login);

        BasicAuthenticator authenticator = new BasicAuthenticator();
        authenticator.setAlwaysUseSession(true);
        context.getPipeline().addValve(authenticator);

        SecurityCollection collection = new SecurityCollection();
        collection.addPatternDecoded(LOGIN_PATH);
        SecurityConstraint constraint = new SecurityConstraint();
        constraint.setAuthConstraint(true);
        constraint.addAuthRole("**");
        constraint.addCollection(collection);
        context.addConstraint(constraint);

        Tomcat.addServlet(context, "login", new HttpServlet() {
            @Override
            protected void doGet(HttpServletRequest request, HttpServletResponse response) {
                response.setStatus(HttpServletResponse.SC_NO_CONTENT);
            }
        });
        context.addServletMappingDecoded(LOGIN_PATH, "login");
    }

    //--------------------------------------------------------------------------
    //
    // Messages
    //
    //--------------------------------------------------------------------------

    public static CommandMessage ping(String dsId) {
        CommandMessage ping = new CommandMessage(CommandMessage.CLIENT_PING_OPERATION);
        ping.setMessageId(UUIDUtils.createUUID());
        ping.setHeader(Message.FLEX_CLIENT_ID_HEADER, dsId != null ? dsId : "nil");
        return ping;
    }

    public static ActionMessage packet(String responseUri, Message message) {
        ActionMessage packet = new ActionMessage();
        packet.setVersion(3);
        packet.addBody(new MessageBody(null, responseUri, new Object[]{message}));
        return packet;
    }

    public static Object data(ActionMessage packet) {
        return packet.getBody(0).getData();
    }

    public static Map<String, ActionMessage> byTarget(ActionMessage... packets) {
        Map<String, ActionMessage> byTarget = new HashMap<String, ActionMessage>();

        for (ActionMessage packet : packets)
            byTarget.put(packet.getBody(0).getTargetURI(), packet);

        return byTarget;
    }

    public static byte[] serialize(ActionMessage packet) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        AmfMessageSerializer serializer = new AmfMessageSerializer();
        serializer.initialize(SerializationContext.getSerializationContext(), out, null);
        serializer.writeMessage(packet);
        return out.toByteArray();
    }

    public static ActionMessage deserialize(byte[] bytes) throws IOException {
        ActionMessage packet = new ActionMessage();
        AmfMessageDeserializer deserializer = new AmfMessageDeserializer();
        deserializer.initialize(SerializationContext.getSerializationContext(), new ByteArrayInputStream(bytes), null);

        try {
            deserializer.readMessage(packet, new ActionContext());
        } catch (ClassNotFoundException e) {
            throw new IOException(e);
        }

        return packet;
    }

    private static void deleteRecursively(File file) {
        File[] children = file.listFiles();

        if (children != null) {
            for (File child : children)
                deleteRecursively(child);
        }

        file.delete();
    }

    //--------------------------------------------------------------------------
    //
    // Clients
    //
    //--------------------------------------------------------------------------

    /** An HTTP client of the AMF endpoint, which keeps the session cookie. */
    public static final class HttpClient {

        private final WebSocketAMFTestServer server;

        public String cookie;

        public String dsId;

        HttpClient(WebSocketAMFTestServer server) {
            this.server = server;
        }

        /** Logs in to the container, which remembers the user for the session. */
        public void logIn(String name, String password) throws IOException {
            HttpURLConnection connection = (HttpURLConnection) new URL(server.url(LOGIN_PATH)).openConnection();
            connection.setRequestProperty("Cookie", cookie);
            connection.setRequestProperty("Authorization",
                    "Basic " + Base64.getEncoder().encodeToString((name + ":" + password).getBytes(StandardCharsets.UTF_8)));

            assertEquals(HttpServletResponse.SC_NO_CONTENT, connection.getResponseCode());

            // The container changes the session id on login.
            String setCookie = connection.getHeaderField("Set-Cookie");
            if (setCookie != null)
                cookie = setCookie.split(";")[0];
        }

        public ActionMessage post(ActionMessage request) throws IOException {
            HttpURLConnection connection = (HttpURLConnection) new URL(server.url("/messagebroker/amf")).openConnection();
            connection.setRequestMethod("POST");
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/x-amf");

            if (cookie != null)
                connection.setRequestProperty("Cookie", cookie);

            try (OutputStream out = connection.getOutputStream()) {
                out.write(serialize(request));
            }

            String setCookie = connection.getHeaderField("Set-Cookie");
            if (setCookie != null)
                cookie = setCookie.split(";")[0];

            ByteArrayOutputStream body = new ByteArrayOutputStream();
            try (InputStream in = connection.getInputStream()) {
                byte[] buffer = new byte[8192];
                for (int read; (read = in.read(buffer)) != -1; )
                    body.write(buffer, 0, read);
            }

            ActionMessage response = deserialize(body.toByteArray());
            assertTrue(response.getBody(0).getTargetURI().endsWith("/onResult"));
            return response;
        }
    }

    /** A WebSocket AMF client connection. */
    public static final class Socket extends Endpoint implements AutoCloseable {

        private final BlockingQueue<byte[]> frames = new LinkedBlockingQueue<byte[]>();

        private final CompletableFuture<CloseReason> closed = new CompletableFuture<CloseReason>();

        private Session session;

        static Socket open(String url, final String cookie, final String origin) throws Exception {
            ClientEndpointConfig config = ClientEndpointConfig.Builder.create()
                    .configurator(new ClientEndpointConfig.Configurator() {
                        @Override
                        public void beforeRequest(Map<String, List<String>> headers) {
                            if (cookie != null)
                                headers.put("Cookie", Collections.singletonList(cookie));

                            if (origin != null)
                                headers.put("Origin", Collections.singletonList(origin));
                        }
                    })
                    .build();

            Socket socket = new Socket();
            ContainerProvider.getWebSocketContainer().connectToServer(socket, config, URI.create(url));
            return socket;
        }

        @Override
        public void onOpen(Session session, EndpointConfig config) {
            this.session = session;
            session.addMessageHandler(byte[].class, new MessageHandler.Whole<byte[]>() {
                @Override
                public void onMessage(byte[] frame) {
                    frames.add(frame);
                }
            });
        }

        @Override
        public void onClose(Session session, CloseReason closeReason) {
            closed.complete(closeReason);
        }

        public void send(ActionMessage packet) throws IOException {
            session.getBasicRemote().sendBinary(ByteBuffer.wrap(serialize(packet)));
        }

        public ActionMessage next() throws Exception {
            byte[] frame = frames.poll(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertNotNull("no frame arrived", frame);
            return deserialize(frame);
        }

        public CloseReason awaitClose() throws Exception {
            CloseReason reason = closed.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertNull("no frame expected before the close", frames.peek());
            return reason;
        }

        @Override
        public void close() throws IOException {
            if (session != null && session.isOpen())
                session.close();
        }
    }
}
