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

import java.net.URI;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import jakarta.servlet.http.HttpSession;
import jakarta.websocket.HandshakeResponse;
import jakarta.websocket.server.HandshakeRequest;
import jakarta.websocket.server.ServerEndpointConfig;

import flex.messaging.endpoints.WebSocketAMFEndpoint;

/**
 * Admits WebSocket handshakes for a {@link WebSocketAMFEndpoint} and creates a
 * {@link WebSocketConnection} for each.
 * <p>
 * Browsers send the session cookie with a WebSocket handshake from any page, so a connection is
 * only accepted from the endpoint's own origin, or from the configured <code>allowed-origins</code>.
 * Requests without an <code>Origin</code> header don't come from a browser page and are accepted.
 * </p>
 * <p>
 * The handshake and its <code>HttpSession</code> reach the connection through the per-connection
 * copy of the user properties that the container passes to <code>modifyHandshake</code> and
 * <code>onOpen</code>.
 * </p>
 */
public class WebSocketConfigurator extends ServerEndpointConfig.Configurator {

    static final String HANDSHAKE = WebSocketHandshake.class.getName();

    static final String HTTP_SESSION = HttpSession.class.getName();

    /** Set when the handshake came from a foreign origin; the connection is closed as soon as it opens. */
    static final String FOREIGN_ORIGIN = WebSocketConfigurator.class.getName() + ".foreignOrigin";

    private final WebSocketAMFEndpoint endpoint;

    public WebSocketConfigurator(WebSocketAMFEndpoint endpoint) {
        this.endpoint = endpoint;
    }

    /**
     * Rejects origins missing from <code>allowed-origins</code>. Without that list, the
     * same-origin check happens in {@link #modifyHandshake}, which can see the Host header.
     */
    @Override
    public boolean checkOrigin(String originHeaderValue) {
        List<String> allowed = endpoint.getAllowedOrigins();

        if (allowed.isEmpty() || originHeaderValue == null)
            return true;

        return allowed.contains("*") || allowed.contains(originHeaderValue.toLowerCase(Locale.ROOT));
    }

    @Override
    public void modifyHandshake(ServerEndpointConfig config, HandshakeRequest request, HandshakeResponse response) {
        Map<String, Object> properties = config.getUserProperties();
        Map<String, List<String>> headers = request.getHeaders();

        WebSocketHandshake handshake = new WebSocketHandshake(headers, request.getParameterMap(),
                request.getRequestURI() != null ? request.getRequestURI().getPath() : null,
                request.getQueryString(), request.getUserPrincipal(), findUserRoles(request));

        properties.put(HANDSHAKE, handshake);

        Object session = request.getHttpSession();
        if (session instanceof HttpSession)
            properties.put(HTTP_SESSION, session);

        if (endpoint.getAllowedOrigins().isEmpty() && !isSameOrigin(handshake))
            properties.put(FOREIGN_ORIGIN, handshake.getHeader("Origin"));
    }

    /** Asks the container, while it still can, which of the constrained roles the user has. */
    private Set<String> findUserRoles(HandshakeRequest request) {
        Set<String> roles = new HashSet<String>();

        if (request.getUserPrincipal() == null)
            return roles;

        for (String role : endpoint.getConstrainedRoles()) {
            if (request.isUserInRole(role))
                roles.add(role);
        }

        return roles;
    }

    @Override
    public <T> T getEndpointInstance(Class<T> endpointClass) throws InstantiationException {
        return endpointClass.cast(new WebSocketConnection(endpoint));
    }

    /**
     * @return Whether the handshake has no Origin, or one whose host and port match the request's
     * Host (or, behind a proxy, X-Forwarded-Host).
     */
    static boolean isSameOrigin(WebSocketHandshake handshake) {
        String origin = handshake.getHeader("Origin");

        if (origin == null)
            return true;

        URI originUri;
        try {
            originUri = URI.create(origin.trim());
        } catch (IllegalArgumentException malformed) {
            return false;
        }

        if (originUri.getHost() == null)
            return false;

        int defaultPort = "https".equalsIgnoreCase(originUri.getScheme()) ? 443 : 80;
        String originAuthority = authority(originUri.getHost(), originUri.getPort(), defaultPort);

        for (String hostHeader : new String[]{handshake.getHeader("X-Forwarded-Host"), handshake.getHeader("Host")}) {
            if (hostHeader == null)
                continue;

            // X-Forwarded-Host may list every proxy; the first is the one the browser addressed.
            String host = hostHeader.split(",")[0].trim();

            if (originAuthority.equals(hostAuthority(host, defaultPort)))
                return true;
        }

        return false;
    }

    private static String hostAuthority(String host, int defaultPort) {
        int port = -1;
        int colon = host.lastIndexOf(':');

        // A colon inside brackets belongs to an IPv6 address, not a port.
        if (colon > host.lastIndexOf(']')) {
            try {
                port = Integer.parseInt(host.substring(colon + 1));
                host = host.substring(0, colon);
            } catch (NumberFormatException notAPort) {
                return host.toLowerCase(Locale.ROOT);
            }
        }

        return authority(host, port, defaultPort);
    }

    private static String authority(String host, int port, int defaultPort) {
        return host.toLowerCase(Locale.ROOT) + ":" + (port == -1 ? defaultPort : port);
    }
}
