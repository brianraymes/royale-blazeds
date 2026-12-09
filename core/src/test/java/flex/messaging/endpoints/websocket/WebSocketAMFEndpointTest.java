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

import static flex.messaging.endpoints.websocket.WebSocketAMFTestServer.byTarget;
import static flex.messaging.endpoints.websocket.WebSocketAMFTestServer.data;
import static flex.messaging.endpoints.websocket.WebSocketAMFTestServer.packet;
import static flex.messaging.endpoints.websocket.WebSocketAMFTestServer.ping;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import jakarta.websocket.CloseReason.CloseCodes;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import flex.messaging.MessageBroker;
import flex.messaging.MessageClient;
import flex.messaging.MessageClientListener;
import flex.messaging.endpoints.WebSocketAMFEndpoint;
import flex.messaging.endpoints.websocket.WebSocketAMFTestServer.HttpClient;
import flex.messaging.endpoints.websocket.WebSocketAMFTestServer.Socket;
import flex.messaging.io.amf.ActionMessage;
import flex.messaging.messages.AcknowledgeMessage;
import flex.messaging.messages.AsyncMessage;
import flex.messaging.messages.CommandMessage;
import flex.messaging.messages.ErrorMessage;
import flex.messaging.messages.Message;
import flex.messaging.services.MessageService;
import flex.messaging.util.UUIDUtils;

/**
 * Runs {@link WebSocketAMFEndpoint} in an embedded Tomcat, next to an HTTP AMF endpoint for signing in,
 * and talks to it the way a WebSocket AMF channel does.
 */
public class WebSocketAMFEndpointTest {

    private static final String ENDPOINT_ID = "websocket-amf";

    private static final String ENDPOINT_PATH = "/messagebroker/websocketamf";

    private static WebSocketAMFTestServer server;

    @BeforeClass
    public static void startServer() throws Exception {
        server = new WebSocketAMFTestServer()
                .addUser("alice", "secret", "admin")
                .addUser("bob", "secret", "auditor");
        server.start(WebSocketAMFEndpointTest.class, "services-config.xml");
    }

    @AfterClass
    public static void stopServer() throws Exception {
        server.stop();
    }

    //--------------------------------------------------------------------------
    //
    // Tests
    //
    //--------------------------------------------------------------------------

    @Test
    public void requestsGetTheirResponses() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", ping(http.dsId)));
            ActionMessage response = socket.next();

            assertEquals("/1/onResult", response.getBody(0).getTargetURI());
            assertTrue(data(response) instanceof AcknowledgeMessage);
        }
    }

    @Test
    public void servicesSeeTheHandshakeInsteadOfAnHttpRequest() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", publish(http.dsId, "slow", "fast")));
            assertEquals("/1/onResult", socket.next().getBody(0).getTargetURI());

            assertFalse(SlowAdapter.lastHadHttpRequest);
            assertNotNull(SlowAdapter.lastHandshake);
            assertEquals(server.origin(), SlowAdapter.lastHandshake.getHeader("origin"));
            assertEquals(WebSocketAMFTestServer.CONTEXT_PATH + ENDPOINT_PATH, SlowAdapter.lastHandshake.getRequestURI());
        }
    }

    @Test
    public void subscribersReceivePushes() throws Exception {
        HttpClient http = server.signIn();
        String subscription = UUIDUtils.createUUID();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", subscribe(http.dsId, "chat", subscription)));
            assertEquals("/1/onResult", socket.next().getBody(0).getTargetURI());

            http.post(packet("/1", publish(http.dsId, "chat", "hello")));

            ActionMessage push = socket.next();
            assertEquals(WebSocketConnection.PUSH_TARGET_URI, push.getBody(0).getTargetURI());
            assertEquals("hello", ((Message) data(push)).getBody());
            assertEquals(subscription, ((Message) data(push)).getClientId());
        }
    }

    @Test
    public void pushesWaitForTheClientToReconnect() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", subscribe(http.dsId, "chat", UUIDUtils.createUUID())));
            socket.next();
        }

        server.awaitNoConnections(ENDPOINT_ID);
        http.post(packet("/1", publish(http.dsId, "chat", "while you were away")));

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", ping(http.dsId)));

            Map<String, ActionMessage> frames = byTarget(socket.next(), socket.next());
            assertNotNull(frames.get("/1/onResult"));
            assertEquals("while you were away", ((Message) data(frames.get(WebSocketConnection.PUSH_TARGET_URI))).getBody());
        }
    }

    @Test
    public void slowRequestsDoNotHoldUpOthers() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            long start = System.currentTimeMillis();
            socket.send(packet("/1", publish(http.dsId, "slow", "slow")));
            socket.send(packet("/2", ping(http.dsId)));

            assertEquals("/2/onResult", socket.next().getBody(0).getTargetURI());
            assertTrue(System.currentTimeMillis() - start < SlowAdapter.DELAY_MILLIS);
            assertEquals("/1/onResult", socket.next().getBody(0).getTargetURI());
        }
    }

    @Test
    public void subscribeAcknowledgementsPrecedeTheirPushes() throws Exception {
        HttpClient http = server.signIn();
        final MessageService messageService = (MessageService) MessageBroker.getMessageBroker(null).getService("message-service");

        // Publishes the moment the subscription exists, while its subscribe request is still being serviced.
        MessageClientListener publishOnSubscribe = new MessageClientListener() {
            @Override
            public void messageClientCreated(MessageClient messageClient) {
                if ("ordered".equals(messageClient.getDestinationId()))
                    messageService.pushMessageToClients(asyncMessage("ordered", "early"), false);
            }

            @Override
            public void messageClientDestroyed(MessageClient messageClient) {
            }
        };

        MessageClient.addMessageClientCreatedListener(publishOnSubscribe);

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", ping(http.dsId)));
            socket.next();

            socket.send(packet("/2", subscribe(http.dsId, "ordered", UUIDUtils.createUUID())));

            assertEquals("/2/onResult", socket.next().getBody(0).getTargetURI());
            assertEquals("early", ((Message) data(socket.next())).getBody());
        } finally {
            MessageClient.removeMessageClientCreatedListener(publishOnSubscribe);
        }
    }

    @Test
    public void foreignOriginsAreRefused() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, "http://elsewhere.example")) {
            assertEquals(CloseCodes.VIOLATED_POLICY.getCode(), socket.awaitClose().getCloseCode().getCode());
        }
    }

    @Test
    public void connectionsNeedAnHttpSession() throws Exception {
        try (Socket socket = server.openSocket(null, server.origin())) {
            assertEquals(CloseCodes.VIOLATED_POLICY.getCode(), socket.awaitClose().getCloseCode().getCode());
        }
    }

    @Test
    public void plainHttpRequestsAreToldToUpgrade() throws Exception {
        HttpURLConnection connection = (HttpURLConnection) new URL(server.url(ENDPOINT_PATH)).openConnection();

        assertEquals(426, connection.getResponseCode());
        assertEquals("websocket", connection.getHeaderField("Upgrade"));
    }

    @Test
    public void sessionRequestsGiveTheSocketASession() throws Exception {
        HttpURLConnection connection = (HttpURLConnection) new URL(server.url(ENDPOINT_PATH + "?session")).openConnection();

        assertEquals(204, connection.getResponseCode());

        String cookie = connection.getHeaderField("Set-Cookie").split(";")[0];
        try (Socket socket = server.openSocket(cookie, server.origin())) {
            socket.send(packet("/1", ping(null)));
            assertEquals("/1/onResult", socket.next().getBody(0).getTargetURI());
        }
    }

    @Test
    public void sessionsStayAliveWhileConnected() throws Exception {
        HttpClient http = server.signIn();
        String sessionId = http.cookie.substring(http.cookie.indexOf('=') + 1);

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", ping(http.dsId)));
            socket.next();

            assertEquals(-1, server.getContext().getManager().findSession(sessionId).getMaxInactiveInterval());
        }

        server.awaitNoConnections(ENDPOINT_ID);
        assertTrue(server.getContext().getManager().findSession(sessionId).getMaxInactiveInterval() >= WebSocketAMFTestServer.SESSION_TIMEOUT_MINUTES * 60);
    }

    @Test
    public void rolesComeFromTheContainerLoginBeforeTheHandshake() throws Exception {
        HttpClient http = server.signIn();
        http.logIn("alice", "secret");

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", publish(http.dsId, "admins", "allowed")));
            assertEquals("/1/onResult", socket.next().getBody(0).getTargetURI());

            socket.send(packet("/2", publish(http.dsId, "auditors", "denied")));
            assertDenied("/2", socket.next());
        }
    }

    @Test
    public void rolesOfInlineConstraintsAreRecordedToo() throws Exception {
        HttpClient http = server.signIn();
        http.logIn("bob", "secret");

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", publish(http.dsId, "auditors", "allowed")));
            assertEquals("/1/onResult", socket.next().getBody(0).getTargetURI());
        }
    }

    @Test
    public void anonymousSocketsAreNotAuthorized() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", publish(http.dsId, "admins", "denied")));
            assertEquals("/1/onStatus", socket.next().getBody(0).getTargetURI());
        }
    }

    @Test
    public void applicationServerLoginIsRefusedOverTheSocket() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", login(http.dsId, "alice", "secret")));
            ActionMessage response = socket.next();

            assertEquals("/1/onStatus", response.getBody(0).getTargetURI());
            assertTrue(((ErrorMessage) data(response)).faultString.contains("WebSocket"));
        }
    }

    @Test
    public void loggingOutOverTheSocketAnswersBeforeClosing() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", ping(http.dsId)));
            socket.next();

            CommandMessage logout = new CommandMessage(CommandMessage.LOGOUT_OPERATION);
            logout.setMessageId(UUIDUtils.createUUID());
            logout.setDestination("chat");
            logout.setHeader(Message.FLEX_CLIENT_ID_HEADER, http.dsId);
            socket.send(packet("/2", logout));

            assertEquals("/2/onResult", socket.next().getBody(0).getTargetURI());
            assertEquals(CommandMessage.DISCONNECT_OPERATION, ((CommandMessage) data(socket.next())).getOperation());
            assertEquals(CloseCodes.NORMAL_CLOSURE.getCode(), socket.awaitClose().getCloseCode().getCode());
        }
    }

    @Test
    public void endingAContainerLoginClosesTheSocket() throws Exception {
        HttpClient http = server.signIn();
        http.logIn("alice", "secret");

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", ping(http.dsId)));
            socket.next();

            CommandMessage logout = new CommandMessage(CommandMessage.LOGOUT_OPERATION);
            logout.setMessageId(UUIDUtils.createUUID());
            logout.setDestination("chat");
            logout.setHeader(Message.FLEX_CLIENT_ID_HEADER, http.dsId);
            socket.send(packet("/2", logout));

            assertEquals(CloseCodes.VIOLATED_POLICY.getCode(), socket.awaitClose().getCloseCode().getCode());
        }
    }

    @Test
    public void sameOriginMatchesHostAndPort() {
        assertTrue(WebSocketConfigurator.isSameOrigin(handshake(null, "example.com")));
        assertTrue(WebSocketConfigurator.isSameOrigin(handshake("http://example.com:8080", "example.com:8080")));
        assertTrue(WebSocketConfigurator.isSameOrigin(handshake("https://Example.com", "example.com:443")));
        assertTrue(WebSocketConfigurator.isSameOrigin(handshake("http://[::1]:8080", "[::1]:8080")));

        assertFalse(WebSocketConfigurator.isSameOrigin(handshake("http://example.com", "example.com:8080")));
        assertFalse(WebSocketConfigurator.isSameOrigin(handshake("https://elsewhere.example", "example.com")));
        assertFalse(WebSocketConfigurator.isSameOrigin(handshake("null", "example.com")));
    }

    @Test
    public void sameOriginAcceptsTheHostAProxyForwarded() {
        Map<String, List<String>> headers = new HashMap<String, List<String>>();
        headers.put("Origin", Collections.singletonList("https://example.com"));
        headers.put("Host", Collections.singletonList("backend:8080"));
        headers.put("X-Forwarded-Host", Collections.singletonList("example.com, proxy.internal"));

        assertTrue(WebSocketConfigurator.isSameOrigin(new WebSocketHandshake(headers, null, "/", null, null)));
    }

    //--------------------------------------------------------------------------
    //
    // Messages
    //
    //--------------------------------------------------------------------------

    private static CommandMessage subscribe(String dsId, String destination, String clientId) {
        CommandMessage subscribe = new CommandMessage(CommandMessage.SUBSCRIBE_OPERATION);
        subscribe.setMessageId(UUIDUtils.createUUID());
        subscribe.setDestination(destination);
        subscribe.setClientId(clientId);
        subscribe.setHeader(Message.FLEX_CLIENT_ID_HEADER, dsId);
        return subscribe;
    }

    private static CommandMessage login(String dsId, String name, String password) {
        CommandMessage login = new CommandMessage(CommandMessage.LOGIN_OPERATION);
        login.setMessageId(UUIDUtils.createUUID());
        login.setDestination("chat");
        login.setBody(Base64.getEncoder().encodeToString((name + ":" + password).getBytes(StandardCharsets.UTF_8)));
        login.setHeader(Message.FLEX_CLIENT_ID_HEADER, dsId);
        return login;
    }

    private static AsyncMessage publish(String dsId, String destination, String body) {
        AsyncMessage message = asyncMessage(destination, body);
        message.setHeader(Message.FLEX_CLIENT_ID_HEADER, dsId);
        return message;
    }

    private static AsyncMessage asyncMessage(String destination, String body) {
        AsyncMessage message = new AsyncMessage();
        message.setMessageId(UUIDUtils.createUUID());
        message.setClientId(UUIDUtils.createUUID());
        message.setDestination(destination);
        message.setBody(body);
        return message;
    }

    private static void assertDenied(String responseUri, ActionMessage response) {
        assertEquals(responseUri + "/onStatus", response.getBody(0).getTargetURI());
        assertEquals("Client.Authorization", ((ErrorMessage) data(response)).faultCode);
    }

    private static WebSocketHandshake handshake(String origin, String host) {
        Map<String, List<String>> headers = new HashMap<String, List<String>>();

        if (origin != null)
            headers.put("Origin", Collections.singletonList(origin));

        headers.put("Host", Collections.singletonList(host));
        return new WebSocketHandshake(headers, null, "/", null, null);
    }
}
