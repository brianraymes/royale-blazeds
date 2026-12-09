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

/**
 * AMF over WebSockets: the protocol between a WebSocket AMF channel and
 * {@link flex.messaging.endpoints.WebSocketAMFEndpoint}.
 *
 * <h2>Connecting</h2>
 * <p>
 * The client opens a WebSocket to the endpoint's URL, for example
 * <code>wss://example.com/app/messagebroker/websocketamf</code>, from a page that already has an
 * HTTP session with the server: the handshake carries the session cookie, and the connection shares
 * that session's FlexSession and login with the HTTP channels. Without a session, the server closes
 * the connection with code 1008 (policy violation).
 * </p>
 * <p>
 * A client that may not have a session yet first sends a session request: a GET to the endpoint's
 * URL with the <code>http</code> or <code>https</code> scheme and the query parameter
 * <code>session</code>, such as <code>https://example.com/app/messagebroker/websocketamf?session</code>.
 * The server creates the session and answers with 204 (No Content); the session cookie comes with
 * that response. Other plain HTTP requests are answered with 426 (Upgrade Required).
 * </p>
 * <p>
 * Because browsers send cookies with WebSocket handshakes from any page, the server only accepts
 * handshakes whose <code>Origin</code> matches its own host (the <code>Host</code> or
 * <code>X-Forwarded-Host</code> header), or one of the endpoint's <code>allowed-origins</code>.
 * Other origins are refused or closed with code 1008.
 * </p>
 *
 * <h2>Logging in</h2>
 * <p>
 * Custom logins (a <code>LoginCommand</code> that checks credentials itself) work over the
 * connection like over HTTP, and the login applies to the HTTP channels too, since they share the
 * session. Two kinds of login need an HTTP response, so the server refuses them over a WebSocket with
 * a <code>Client.Authentication</code> fault: application server logins, which log the user in to
 * an HTTP request, and logins with <code>recreate-httpsession-after-login</code> set, which give
 * the client a new session cookie. Log in over an HTTP channel before connecting instead.
 * </p>
 * <p>
 * A connection knows the container login of the session as it was when the connection opened: its
 * user and, for each role that a security constraint names, whether the user has it. After a
 * container login, open a new connection.
 * </p>
 *
 * <h2>Frames</h2>
 * <p>
 * Every frame is a binary WebSocket message holding one AMF packet: exactly the body of an AMF
 * channel's HTTP POST (an <code>ActionMessage</code> with AMF3 bodies). Text frames close the
 * connection with code 1003.
 * </p>
 *
 * <h3>Requests and responses</h3>
 * <p>
 * The client sends requests as an AMF channel would: each packet body holds one Flex message
 * (<code>RemotingMessage</code>, <code>CommandMessage</code>, <code>AsyncMessage</code>), with target
 * URI <code>null</code> and a response URI unique on the connection, such as <code>/1</code>.
 * Packets may batch several bodies. The server answers each request packet with one response packet
 * whose bodies target <code>&lt;response URI&gt;/onResult</code> or
 * <code>&lt;response URI&gt;/onStatus</code>, exactly as over HTTP.
 * </p>
 * <p>
 * The server services several requests of a connection at once, so responses can arrive in a
 * different order than their requests were sent. Match them by response URI.
 * </p>
 * <p>
 * The first request identifies the client's FlexClient through the <code>DSId</code> header
 * (<code>nil</code> for a new client; the response carries the assigned id). From then on, the
 * connection carries the messages pushed to that FlexClient. Poll commands are not needed.
 * </p>
 *
 * <h3>Pushed messages</h3>
 * <p>
 * Messages for the client's subscriptions arrive in push packets: every body targets
 * {@value flex.messaging.endpoints.websocket.WebSocketConnection#PUSH_TARGET_URI}, its response URI
 * is <code>null</code>, and its data is the pushed message (an <code>AsyncMessage</code>, in its
 * small form when the client sends small messages). A <code>CommandMessage</code> with the disconnect
 * operation means the server ended the client's session; the client should not reconnect with it.
 * </p>
 * <p>
 * A push for a new subscription never arrives before the response to the subscribe request, which
 * tells the client the subscription's clientId.
 * </p>
 *
 * <h2>Staying connected</h2>
 * <p>
 * The server sends WebSocket pings (every <code>server-to-client-heartbeat-millis</code>) so proxies
 * keep idle connections open. Browsers answer pings without telling the page, so a client that wants
 * to notice a dead connection sends its own heartbeat: a <code>CommandMessage</code> with the client
 * ping operation, like any other request.
 * </p>
 * <p>
 * The session does not expire while a connection uses it. When a connection drops, the FlexClient and
 * its subscriptions remain until the session ends, and messages pushed meanwhile wait on the server.
 * A client that reconnects and sends a request with the same <code>DSId</code> receives them.
 * </p>
 *
 * <h2>Close codes</h2>
 * <ul>
 * <li>1000: the server closed the connection deliberately, after pushing a disconnect command.</li>
 * <li>1001: the endpoint stopped, or a frame could not be sent in time.</li>
 * <li>1003: a text frame, or a frame that isn't AMF.</li>
 * <li>1008: no HTTP session, or an origin that isn't allowed. The container also closes with 1008
 * when the session of a container login ends, as the WebSocket specification requires; the request
 * that ended it, such as a logout, gets no response.</li>
 * <li>1009: a frame larger than <code>max-message-bytes</code>.</li>
 * <li>1013: the client sent more than <code>max-queued-requests</code> requests ahead of their
 * responses, or fell more than <code>max-pending-outbound-frames</code> frames behind. The frames
 * that were waiting are dropped, so after reconnecting the client should refresh what it shows.</li>
 * </ul>
 */
package flex.messaging.endpoints.websocket;
