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
package flex.messaging.endpoints;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import jakarta.servlet.ServletContext;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpSession;
import jakarta.websocket.CloseReason;
import jakarta.websocket.CloseReason.CloseCodes;
import jakarta.websocket.DeploymentException;
import jakarta.websocket.server.ServerContainer;
import jakarta.websocket.server.ServerEndpointConfig;

import flex.management.runtime.messaging.endpoints.WebSocketAMFEndpointControl;
import flex.messaging.Destination;
import flex.messaging.FlexSession;
import flex.messaging.HttpFlexSession;
import flex.messaging.HttpFlexSessionProvider;
import flex.messaging.MessageBroker;
import flex.messaging.config.ConfigMap;
import flex.messaging.config.ConfigurationException;
import flex.messaging.config.SecurityConstraint;
import flex.messaging.endpoints.amf.AMFFilter;
import flex.messaging.endpoints.amf.BatchProcessFilter;
import flex.messaging.endpoints.amf.LegacyFilter;
import flex.messaging.endpoints.amf.MessageBrokerFilter;
import flex.messaging.endpoints.amf.SerializationFilter;
import flex.messaging.endpoints.websocket.SubscribeOrderFilter;
import flex.messaging.endpoints.websocket.WebSocketConfigurator;
import flex.messaging.endpoints.websocket.WebSocketConnection;
import flex.messaging.io.amf.ActionContext;
import flex.messaging.log.Log;
import flex.messaging.log.LogCategories;
import flex.messaging.messages.Message;
import flex.messaging.services.Service;

/**
 * An endpoint that carries AMF over WebSocket connections: requests, their responses and pushed
 * messages travel over one connection per client, in both directions, as they happen. See
 * {@link flex.messaging.endpoints.websocket} for the protocol.
 * <p>
 * The endpoint registers its path with the container's <code>jakarta.websocket</code> server when it
 * starts, so the <code>MessageBroker</code> must start while the web application deploys (a
 * <code>MessageBrokerServlet</code> with <code>load-on-startup</code>, for example). Connections share
 * the <code>HttpSession</code> of the page that opens them, so a client connects over HTTP first
 * (to log in, for instance) and keeps using that session's FlexSession and login over the WebSocket.
 * </p>
 * <p>
 * Properties, all optional:
 * </p>
 * <pre>
 * &lt;properties&gt;
 *     &lt;!-- Requests serviced at once per connection; others wait their turn. --&gt;
 *     &lt;max-concurrent-requests&gt;4&lt;/max-concurrent-requests&gt;
 *     &lt;!-- Requests a connection may have waiting; more closes it. --&gt;
 *     &lt;max-queued-requests&gt;100&lt;/max-queued-requests&gt;
 *     &lt;!-- The largest request frame accepted, in bytes. --&gt;
 *     &lt;max-message-bytes&gt;10485760&lt;/max-message-bytes&gt;
 *     &lt;!-- Frames waiting to be sent to one client; a client that falls further behind is disconnected. --&gt;
 *     &lt;max-pending-outbound-frames&gt;1000&lt;/max-pending-outbound-frames&gt;
 *     &lt;!-- How long sending one frame may take before the client counts as gone. --&gt;
 *     &lt;send-timeout-millis&gt;30000&lt;/send-timeout-millis&gt;
 *     &lt;!-- WebSocket pings that keep proxies from dropping idle connections; 0 sends none. --&gt;
 *     &lt;server-to-client-heartbeat-millis&gt;30000&lt;/server-to-client-heartbeat-millis&gt;
 *     &lt;!-- Threads that service requests and send frames, shared by all connections. --&gt;
 *     &lt;worker-threads&gt;32&lt;/worker-threads&gt;
 *     &lt;!-- Pages on other origins allowed to connect; without these, only the endpoint's own origin. --&gt;
 *     &lt;allowed-origins&gt;
 *         &lt;origin&gt;https://www.example.com&lt;/origin&gt;
 *     &lt;/allowed-origins&gt;
 *     &lt;!-- Whether a closed connection ends its subscriptions, or keeps them for the client's reconnect. --&gt;
 *     &lt;invalidate-messageclient-on-close&gt;false&lt;/invalidate-messageclient-on-close&gt;
 * &lt;/properties&gt;
 * </pre>
 */
public class WebSocketAMFEndpoint extends AbstractEndpoint {

    public static final String LOG_CATEGORY = LogCategories.ENDPOINT_WEBSOCKET_AMF;

    public static final String MAX_CONCURRENT_REQUESTS = "max-concurrent-requests";

    public static final String MAX_QUEUED_REQUESTS = "max-queued-requests";

    public static final String MAX_MESSAGE_BYTES = "max-message-bytes";

    public static final String MAX_PENDING_OUTBOUND_FRAMES = "max-pending-outbound-frames";

    public static final String SEND_TIMEOUT_MILLIS = "send-timeout-millis";

    public static final String SERVER_TO_CLIENT_HEARTBEAT_MILLIS = "server-to-client-heartbeat-millis";

    public static final String WORKER_THREADS = "worker-threads";

    public static final String ALLOWED_ORIGINS = "allowed-origins";

    public static final String ORIGIN = "origin";

    public static final String INVALIDATE_MESSAGECLIENT_ON_CLOSE = "invalidate-messageclient-on-close";

    /** The HTTP status for a plain request to a WebSocket URL. */
    private static final int SC_UPGRADE_REQUIRED = 426;

    /**
     * The query parameter of a session request, which a client sends before opening a socket.
     */
    public static final String SESSION_PARAMETER = "session";

    private int maxConcurrentRequests = 4;

    private int maxQueuedRequests = 100;

    private int maxMessageBytes = 10 * 1024 * 1024;

    private int maxPendingOutboundFrames = 1000;

    private long sendTimeoutMillis = 30000;

    private long heartbeatMillis = 30000;

    private int workerThreads = 32;

    private List<String> allowedOrigins = Collections.emptyList();

    private boolean invalidateMessageClientOnClose;

    private AMFFilter filterChain;

    private ThreadPoolExecutor workers;

    private ScheduledExecutorService heartbeats;

    /** The container's registration can't be undone, so a restarted endpoint reuses it. */
    private boolean registered;

    private final Set<WebSocketConnection> connections = Collections.newSetFromMap(new ConcurrentHashMap<WebSocketConnection, Boolean>());

    private WebSocketAMFEndpointControl controller;

    public WebSocketAMFEndpoint() {
        this(false);
    }

    public WebSocketAMFEndpoint(boolean enableManagement) {
        super(enableManagement);
    }

    //--------------------------------------------------------------------------
    //
    // Initialize, validate, start, and stop methods
    //
    //--------------------------------------------------------------------------

    @Override
    public void initialize(String id, ConfigMap properties) {
        super.initialize(id, properties);

        validateEndpointProtocol();

        if (properties != null && properties.size() > 0) {
            maxConcurrentRequests = positive(properties, MAX_CONCURRENT_REQUESTS, maxConcurrentRequests);
            maxQueuedRequests = Math.max(0, properties.getPropertyAsInt(MAX_QUEUED_REQUESTS, maxQueuedRequests));
            maxMessageBytes = positive(properties, MAX_MESSAGE_BYTES, maxMessageBytes);
            maxPendingOutboundFrames = positive(properties, MAX_PENDING_OUTBOUND_FRAMES, maxPendingOutboundFrames);
            sendTimeoutMillis = Math.max(1, properties.getPropertyAsLong(SEND_TIMEOUT_MILLIS, sendTimeoutMillis));
            heartbeatMillis = Math.max(0, properties.getPropertyAsLong(SERVER_TO_CLIENT_HEARTBEAT_MILLIS, heartbeatMillis));
            workerThreads = positive(properties, WORKER_THREADS, workerThreads);
            invalidateMessageClientOnClose = properties.getPropertyAsBoolean(INVALIDATE_MESSAGECLIENT_ON_CLOSE, false);
            allowedOrigins = readAllowedOrigins(properties);
        }

        filterChain = createFilterChain();
    }

    @Override
    public void start() {
        if (isStarted())
            return;

        super.start();

        if (!isStarted())
            return;

        workers = new ThreadPoolExecutor(workerThreads, workerThreads, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<Runnable>(), threads("worker"));
        workers.allowCoreThreadTimeOut(true);
        heartbeats = Executors.newSingleThreadScheduledExecutor(threads("heartbeat"));

        if (!registered)
            register();
    }

    @Override
    public void stop() {
        if (!isStarted())
            return;

        for (WebSocketConnection connection : new ArrayList<WebSocketConnection>(connections))
            connection.close(new CloseReason(CloseCodes.GOING_AWAY, "Endpoint stopped"));

        super.stop();

        // Let the connections' close frames go out before the workers stop.
        workers.shutdown();
        try {
            workers.awaitTermination(sendTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        workers.shutdownNow();
        heartbeats.shutdownNow();
    }

    /**
     * Plain HTTP requests can't use this endpoint. A session request (a GET with the query parameter
     * {@value #SESSION_PARAMETER}) is answered with 204 No Content: it only makes sure the client has
     * a session, which MessageBrokerServlet creates, before it opens a socket. Other requests are told
     * to upgrade (426).
     */
    @Override
    public void service(HttpServletRequest req, HttpServletResponse res) {
        super.service(req, res);

        try {
            if ("GET".equals(req.getMethod()) && req.getParameter(SESSION_PARAMETER) != null) {
                res.setHeader("Cache-Control", "no-store");
                res.setStatus(HttpServletResponse.SC_NO_CONTENT);
                return;
            }

            res.setHeader("Upgrade", "websocket");
            res.sendError(SC_UPGRADE_REQUIRED);
        } catch (IOException ignore) {
            // The client is gone.
        }
    }

    //--------------------------------------------------------------------------
    //
    // Used by WebSocketConnection; not intended for public use.
    //
    //--------------------------------------------------------------------------

    /**
     * @param httpSession The session the WebSocket handshake carried.
     * @return The FlexSession wrapping it, which the HTTP endpoints share.
     */
    public HttpFlexSession getFlexSession(HttpSession httpSession) {
        HttpFlexSessionProvider provider = (HttpFlexSessionProvider) getMessageBroker().getFlexSessionManager()
                .getFlexSessionProvider(HttpFlexSession.class);

        if (provider == null) {
            // No MessageBrokerServlet registered one; the same applies to its own requests.
            provider = new HttpFlexSessionProvider();
            getMessageBroker().getFlexSessionManager().registerFlexSessionProvider(HttpFlexSession.class, provider);
        }

        return provider.getOrCreateSession(httpSession);
    }

    /**
     * Lists the roles that security constraints name: the shared constraints, which destinations,
     * messaging send/subscribe constraints and remoting methods refer to, and those declared inline on
     * destinations. The handshake records which of them the user has, since <code>isUserInRole</code>
     * can't be asked once the handshake is over.
     *
     * @return The role names.
     */
    public Set<String> getConstrainedRoles() {
        Set<String> roles = new HashSet<String>();
        MessageBroker broker = getMessageBroker();

        if (broker.getSecuritySettings() != null) {
            for (SecurityConstraint constraint : broker.getSecuritySettings().getConstraints())
                addRoles(constraint, roles);
        }

        for (Service service : broker.getServices().values()) {
            for (Destination destination : service.getDestinations().values())
                addRoles(destination.getSecurityConstraint(), roles);
        }

        return roles;
    }

    private static void addRoles(SecurityConstraint constraint, Set<String> roles) {
        if (constraint == null || constraint.getRoles() == null)
            return;

        for (Object role : constraint.getRoles()) {
            if (role != null)
                roles.add(role.toString());
        }
    }

    public AMFFilter getFilterChain() {
        return filterChain;
    }

    public void execute(Runnable task) {
        workers.execute(task);
    }

    public void connectionOpened(final WebSocketConnection connection) {
        connections.add(connection);

        if (heartbeatMillis > 0) {
            connection.setHeartbeat(heartbeats.scheduleWithFixedDelay(new Runnable() {
                @Override
                public void run() {
                    connection.ping();
                }
            }, heartbeatMillis, heartbeatMillis, TimeUnit.MILLISECONDS));
        }
    }

    public void connectionClosed(WebSocketConnection connection) {
        connections.remove(connection);
    }

    /**
     * Readies a message for pushing: converts it to its small form when the client accepts those.
     *
     * @param message The message to push.
     * @return The message to serialize.
     */
    public Message preparePush(Message message) {
        FlexSession session = flex.messaging.FlexContext.getFlexSession();

        if (session != null && session.useSmallMessages())
            return convertToSmallMessage(message);

        return message;
    }

    public void countBytes(ActionContext context) {
        if (controller != null) {
            controller.addToBytesDeserialized(context.getDeserializedBytes());
            controller.addToBytesSerialized(context.getSerializedBytes());
        }
    }

    public void countPushes(int count) {
        if (controller != null)
            controller.addToPushCount(count);
    }

    //--------------------------------------------------------------------------
    //
    // Settings
    //
    //--------------------------------------------------------------------------

    public int getConnectionCount() {
        return connections.size();
    }

    public int getMaxConcurrentRequests() {
        return maxConcurrentRequests;
    }

    public void setMaxConcurrentRequests(int maxConcurrentRequests) {
        this.maxConcurrentRequests = Math.max(1, maxConcurrentRequests);
    }

    public int getMaxQueuedRequests() {
        return maxQueuedRequests;
    }

    public void setMaxQueuedRequests(int maxQueuedRequests) {
        this.maxQueuedRequests = Math.max(0, maxQueuedRequests);
    }

    public int getMaxMessageBytes() {
        return maxMessageBytes;
    }

    public void setMaxMessageBytes(int maxMessageBytes) {
        this.maxMessageBytes = Math.max(1, maxMessageBytes);
    }

    public int getMaxPendingOutboundFrames() {
        return maxPendingOutboundFrames;
    }

    public void setMaxPendingOutboundFrames(int maxPendingOutboundFrames) {
        this.maxPendingOutboundFrames = Math.max(1, maxPendingOutboundFrames);
    }

    public long getSendTimeoutMillis() {
        return sendTimeoutMillis;
    }

    public void setSendTimeoutMillis(long sendTimeoutMillis) {
        this.sendTimeoutMillis = Math.max(1, sendTimeoutMillis);
    }

    public long getServerToClientHeartbeatMillis() {
        return heartbeatMillis;
    }

    public void setServerToClientHeartbeatMillis(long heartbeatMillis) {
        this.heartbeatMillis = Math.max(0, heartbeatMillis);
    }

    public int getWorkerThreads() {
        return workerThreads;
    }

    public void setWorkerThreads(int workerThreads) {
        this.workerThreads = Math.max(1, workerThreads);
    }

    /**
     * @return The origins allowed to connect, lowercase; empty to allow only the endpoint's own.
     */
    public List<String> getAllowedOrigins() {
        return allowedOrigins;
    }

    public void setAllowedOrigins(List<String> allowedOrigins) {
        List<String> lowercase = new ArrayList<String>();

        if (allowedOrigins != null) {
            for (String origin : allowedOrigins)
                lowercase.add(origin.trim().toLowerCase(Locale.ROOT));
        }

        this.allowedOrigins = Collections.unmodifiableList(lowercase);
    }

    public boolean isInvalidateMessageClientOnClose() {
        return invalidateMessageClientOnClose;
    }

    public void setInvalidateMessageClientOnClose(boolean invalidateMessageClientOnClose) {
        this.invalidateMessageClientOnClose = invalidateMessageClientOnClose;
    }

    //--------------------------------------------------------------------------
    //
    // Protected/private methods
    //
    //--------------------------------------------------------------------------

    /**
     * The AMF endpoint's chain, minus the URL session rewriting a WebSocket has no use for, plus
     * {@link SubscribeOrderFilter}.
     */
    protected AMFFilter createFilterChain() {
        AMFFilter serializationFilter = new SerializationFilter(getLogCategory());
        AMFFilter batchFilter = new BatchProcessFilter();
        AMFFilter envelopeFilter = new LegacyFilter(this);
        AMFFilter subscribeOrderFilter = new SubscribeOrderFilter();
        AMFFilter messageBrokerFilter = new MessageBrokerFilter(this);

        serializationFilter.setNext(batchFilter);
        batchFilter.setNext(envelopeFilter);
        envelopeFilter.setNext(subscribeOrderFilter);
        subscribeOrderFilter.setNext(messageBrokerFilter);

        return serializationFilter;
    }

    @Override
    protected String getLogCategory() {
        return LOG_CATEGORY;
    }

    @Override
    protected String getDeserializerClassName() {
        return "flex.messaging.io.amf.AmfMessageDeserializer";
    }

    @Override
    protected String getSerializerClassName() {
        return "flex.messaging.io.amf.AmfMessageSerializer";
    }

    @Override
    protected String getSecureProtocolScheme() {
        return "wss";
    }

    @Override
    protected String getInsecureProtocolScheme() {
        return "ws";
    }

    @Override
    protected void setupEndpointControl(MessageBroker broker) {
        controller = new WebSocketAMFEndpointControl(this, broker.getControl());
        controller.register();
        setControl(controller);
    }

    private void register() {
        ServletContext servletContext = getMessageBroker().getServletContext();

        if (servletContext == null)
            throw configurationError("the MessageBroker has no ServletContext");

        ServerContainer container = (ServerContainer) servletContext.getAttribute(ServerContainer.class.getName());

        if (container == null)
            throw configurationError("the container does not support jakarta.websocket");

        String path = getParsedUrl(servletContext.getContextPath());

        try {
            container.addEndpoint(ServerEndpointConfig.Builder.create(WebSocketConnection.class, path)
                    .configurator(new WebSocketConfigurator(this))
                    .build());
            registered = true;
        } catch (DeploymentException | IllegalStateException e) {
            ConfigurationException ce = configurationError("the container refused the path '" + path
                    + "' (WebSocket endpoints can only be added while the web application deploys)");
            ce.setRootCause(e);
            throw ce;
        }

        if (Log.isInfo())
            log.info("Endpoint with id '" + getId() + "' accepts WebSocket connections at '" + path + "'.");
    }

    private ConfigurationException configurationError(String why) {
        ConfigurationException ce = new ConfigurationException();
        ce.setMessage("WebSocket endpoint '" + getId() + "' cannot start: " + why + ".");
        return ce;
    }

    private ThreadFactory threads(final String role) {
        final AtomicInteger count = new AtomicInteger();

        return new ThreadFactory() {
            @Override
            public Thread newThread(Runnable task) {
                Thread thread = new Thread(task, "WebSocketAMFEndpoint-" + getId() + "-" + role + "-" + count.incrementAndGet());
                thread.setDaemon(true);
                return thread;
            }
        };
    }

    private static int positive(ConfigMap properties, String name, int defaultValue) {
        return Math.max(1, properties.getPropertyAsInt(name, defaultValue));
    }

    private List<String> readAllowedOrigins(ConfigMap properties) {
        ConfigMap origins = properties.getPropertyAsMap(ALLOWED_ORIGINS, null);
        List<String> list = new ArrayList<String>();

        if (origins != null) {
            for (Object origin : origins.getPropertyAsList(ORIGIN, Collections.emptyList()))
                list.add(String.valueOf(origin));
        }

        setAllowedOrigins(list);
        return allowedOrigins;
    }
}
