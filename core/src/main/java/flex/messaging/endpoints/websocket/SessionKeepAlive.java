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

import jakarta.servlet.http.HttpSession;

/**
 * Keeps an <code>HttpSession</code> alive while WebSocket connections use it.
 * <p>
 * WebSocket messages are not HTTP requests, so they never count as session activity: a session
 * used only over a WebSocket would expire after its idle timeout even though the client is busy.
 * While any connection holds the session, it gets no idle timeout. When the last one lets go, the
 * session gets its configured idle timeout counted from that moment, not from its last HTTP request
 * (the Servlet API can only extend the timeout, not mark the session as accessed). The configured
 * timeout is restored the next time a connection holds the session, or stays extended until then.
 * </p>
 */
final class SessionKeepAlive {

    /** How many connections hold the session. */
    private static final String HOLDS = SessionKeepAlive.class.getName() + ".holds";

    /** The session's configured idle timeout, while a hold or the extension after one is in effect. */
    private static final String CONFIGURED_TIMEOUT = SessionKeepAlive.class.getName() + ".configuredTimeout";

    private SessionKeepAlive() {
    }

    /**
     * Marks the session as in use by one more connection.
     *
     * @param session The session.
     * @return Whether the session is held; false when it was already invalidated.
     */
    static boolean hold(HttpSession session) {
        try {
            synchronized (session) {
                Integer holds = (Integer) session.getAttribute(HOLDS);

                if (holds == null) {
                    if (session.getAttribute(CONFIGURED_TIMEOUT) == null)
                        session.setAttribute(CONFIGURED_TIMEOUT, session.getMaxInactiveInterval());

                    session.setMaxInactiveInterval(-1);
                    holds = 0;
                }

                session.setAttribute(HOLDS, holds + 1);
                return true;
            }
        } catch (IllegalStateException invalidated) {
            return false;
        }
    }

    /**
     * Marks the session as in use by one connection fewer.
     *
     * @param session The session.
     */
    static void release(HttpSession session) {
        try {
            synchronized (session) {
                Integer holds = (Integer) session.getAttribute(HOLDS);

                if (holds == null)
                    return;

                if (holds > 1) {
                    session.setAttribute(HOLDS, holds - 1);
                    return;
                }

                session.removeAttribute(HOLDS);
                session.setMaxInactiveInterval(timeoutFromNow(session));
            }
        } catch (IllegalStateException invalidated) {
            // Nothing to restore.
        }
    }

    /**
     * @return The configured idle timeout, extended by how long the session has gone without an HTTP request.
     */
    private static int timeoutFromNow(HttpSession session) {
        Integer configured = (Integer) session.getAttribute(CONFIGURED_TIMEOUT);

        if (configured == null || configured <= 0) {
            session.removeAttribute(CONFIGURED_TIMEOUT);
            return configured != null ? configured : -1;
        }

        long idleSeconds = Math.max(0, (System.currentTimeMillis() - session.getLastAccessedTime()) / 1000);

        if (idleSeconds == 0) {
            session.removeAttribute(CONFIGURED_TIMEOUT);
            return configured;
        }

        return (int) Math.min(Integer.MAX_VALUE, idleSeconds + configured);
    }
}
