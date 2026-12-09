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

import java.security.Principal;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The HTTP request that opened a WebSocket connection, as far as the WebSocket API exposes it.
 * <p>
 * Messages that arrive over a WebSocket have no <code>HttpServletRequest</code>, so
 * <code>FlexContext.getHttpRequest()</code> returns null for them. Code that needs request details
 * reads them from <code>FlexContext.getWebSocketHandshake()</code> instead. The WebSocket API does
 * not expose the remote address; behind a proxy, read it from its forwarding headers
 * (<code>X-Forwarded-For</code>, <code>X-Real-IP</code>).
 * </p>
 * <p>
 * The handshake request is gone by the time messages arrive, so <code>isUserInRole</code> can't be
 * asked later. Instead, the endpoint asks it during the handshake for every role named by a security
 * constraint, and {@link #isUserInRole(String)} answers from that record.
 * </p>
 */
public final class WebSocketHandshake {

    private final Map<String, List<String>> headers;

    private final Map<String, List<String>> parameters;

    private final String requestURI;

    private final String queryString;

    private final Principal userPrincipal;

    private final Set<String> userRoles;

    /**
     * @param headers       The request headers; names are matched case-insensitively.
     * @param parameters    The query string parameters.
     * @param requestURI    The request URI.
     * @param queryString   The query string, or null.
     * @param userPrincipal The container-authenticated user, or null.
     */
    public WebSocketHandshake(Map<String, List<String>> headers, Map<String, List<String>> parameters,
                              String requestURI, String queryString, Principal userPrincipal) {
        this(headers, parameters, requestURI, queryString, userPrincipal, null);
    }

    /**
     * @param headers       The request headers; names are matched case-insensitively.
     * @param parameters    The query string parameters.
     * @param requestURI    The request URI.
     * @param queryString   The query string, or null.
     * @param userPrincipal The container-authenticated user, or null.
     * @param userRoles     The roles the container said the user has, of those asked about during the handshake.
     */
    public WebSocketHandshake(Map<String, List<String>> headers, Map<String, List<String>> parameters,
                              String requestURI, String queryString, Principal userPrincipal, Set<String> userRoles) {
        TreeMap<String, List<String>> caseInsensitive = new TreeMap<String, List<String>>(String.CASE_INSENSITIVE_ORDER);

        if (headers != null)
            caseInsensitive.putAll(headers);

        this.headers = Collections.unmodifiableMap(caseInsensitive);
        this.parameters = parameters != null ? Collections.unmodifiableMap(parameters) : Collections.<String, List<String>>emptyMap();
        this.requestURI = requestURI;
        this.queryString = queryString;
        this.userPrincipal = userPrincipal;
        this.userRoles = userRoles != null ? Collections.unmodifiableSet(new HashSet<String>(userRoles)) : Collections.<String>emptySet();
    }

    /**
     * @param name The header name, in any case.
     * @return The header's first value, or null when the request didn't have it.
     */
    public String getHeader(String name) {
        List<String> values = headers.get(name);
        return values != null && !values.isEmpty() ? values.get(0) : null;
    }

    /**
     * @param name The header name, in any case.
     * @return All of the header's values; empty when the request didn't have it.
     */
    public List<String> getHeaders(String name) {
        List<String> values = headers.get(name);
        return values != null ? Collections.unmodifiableList(values) : Collections.<String>emptyList();
    }

    public Set<String> getHeaderNames() {
        return headers.keySet();
    }

    /**
     * @param name The query string parameter name.
     * @return The parameter's first value, or null.
     */
    public String getParameter(String name) {
        List<String> values = parameters.get(name);
        return values != null && !values.isEmpty() ? values.get(0) : null;
    }

    public Map<String, List<String>> getParameterMap() {
        return parameters;
    }

    public String getRequestURI() {
        return requestURI;
    }

    public String getQueryString() {
        return queryString;
    }

    /**
     * @return The user the container authenticated for the handshake request, or null.
     */
    public Principal getUserPrincipal() {
        return userPrincipal;
    }

    /**
     * @param role A role named by a security constraint.
     * @return Whether the container said, during the handshake, that the user has the role.
     */
    public boolean isUserInRole(String role) {
        return userRoles.contains(role);
    }

    /**
     * @return The roles the container said the user has, of those named by security constraints at the handshake.
     */
    public Set<String> getUserRoles() {
        return userRoles;
    }
}
