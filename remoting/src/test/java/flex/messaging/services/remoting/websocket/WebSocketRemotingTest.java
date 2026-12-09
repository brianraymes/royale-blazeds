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
package flex.messaging.services.remoting.websocket;

import static flex.messaging.endpoints.websocket.WebSocketAMFTestServer.data;
import static flex.messaging.endpoints.websocket.WebSocketAMFTestServer.packet;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import flex.messaging.endpoints.websocket.WebSocketAMFTestServer;
import flex.messaging.endpoints.websocket.WebSocketAMFTestServer.HttpClient;
import flex.messaging.endpoints.websocket.WebSocketAMFTestServer.Socket;
import flex.messaging.io.amf.ActionMessage;
import flex.messaging.messages.AcknowledgeMessage;
import flex.messaging.messages.ErrorMessage;
import flex.messaging.messages.Message;
import flex.messaging.messages.RemotingMessage;
import flex.messaging.util.UUIDUtils;

/**
 * Calls Java remoting destinations over a WebSocket AMF endpoint.
 */
public class WebSocketRemotingTest {

    private static WebSocketAMFTestServer server;

    @BeforeClass
    public static void startServer() throws Exception {
        server = new WebSocketAMFTestServer().addUser("alice", "secret", "admin");
        server.start(WebSocketRemotingTest.class, "services-config.xml");
    }

    @AfterClass
    public static void stopServer() throws Exception {
        server.stop();
    }

    @Test
    public void callsGetTheirResults() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", call(http.dsId, "echo", "echo", "hello")));
            ActionMessage response = socket.next();

            assertEquals("/1/onResult", response.getBody(0).getTargetURI());
            assertEquals("hello", ((AcknowledgeMessage) data(response)).getBody());
        }
    }

    @Test
    public void exceptionsBecomeFaults() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", call(http.dsId, "echo", "fail", "on purpose")));
            ActionMessage response = socket.next();

            assertEquals("/1/onStatus", response.getBody(0).getTargetURI());
            assertTrue(((ErrorMessage) data(response)).faultString.contains("on purpose"));
        }
    }

    @Test
    public void slowCallsDoNotHoldUpOthers() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", call(http.dsId, "echo", "echoSlowly", "slow")));
            socket.send(packet("/2", call(http.dsId, "echo", "echo", "fast")));

            assertEquals("/2/onResult", socket.next().getBody(0).getTargetURI());
            assertEquals("/1/onResult", socket.next().getBody(0).getTargetURI());
        }
    }

    @Test
    public void callsSeeTheHandshake() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            socket.send(packet("/1", call(http.dsId, "echo", "header", "Origin")));

            assertEquals(server.origin(), ((AcknowledgeMessage) data(socket.next())).getBody());
        }
    }

    @Test
    public void protectedDestinationsNeedTheRoleFromTheHandshake() throws Exception {
        HttpClient anonymous = server.signIn();
        HttpClient admin = server.signIn();
        admin.logIn("alice", "secret");

        try (Socket denied = server.openSocket(anonymous.cookie, server.origin());
             Socket allowed = server.openSocket(admin.cookie, server.origin())) {
            denied.send(packet("/1", call(anonymous.dsId, "admin-echo", "echo", "no")));
            allowed.send(packet("/1", call(admin.dsId, "admin-echo", "echo", "yes")));

            assertEquals("/1/onStatus", denied.next().getBody(0).getTargetURI());
            assertEquals("yes", ((AcknowledgeMessage) data(allowed.next())).getBody());
        }
    }

    @Test
    public void batchedCallsAnswerInOnePacket() throws Exception {
        HttpClient http = server.signIn();

        try (Socket socket = server.openSocket(http.cookie, server.origin())) {
            ActionMessage batch = packet("/1", call(http.dsId, "echo", "echo", "first"));
            batch.addBody(packet("/2", call(http.dsId, "echo", "echo", "second")).getBody(0));
            socket.send(batch);

            ActionMessage response = socket.next();
            assertEquals(2, response.getBodyCount());
            assertEquals("/1/onResult", response.getBody(0).getTargetURI());
            assertEquals("second", ((AcknowledgeMessage) response.getBody(1).getData()).getBody());
        }
    }

    private static RemotingMessage call(String dsId, String destination, String operation, Object... arguments) {
        RemotingMessage call = new RemotingMessage();
        call.setMessageId(UUIDUtils.createUUID());
        call.setClientId(UUIDUtils.createUUID());
        call.setDestination(destination);
        call.setOperation(operation);
        call.setBody(arguments);
        call.setHeader(Message.FLEX_CLIENT_ID_HEADER, dsId);
        return call;
    }
}
