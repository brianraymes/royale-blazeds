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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import jakarta.servlet.http.HttpSession;
import jakarta.websocket.CloseReason;
import jakarta.websocket.CloseReason.CloseCodes;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.MessageHandler;
import jakarta.websocket.Session;

import flex.messaging.FlexContext;
import flex.messaging.FlexSession;
import flex.messaging.FlexSessionListener;
import flex.messaging.HttpFlexSession;
import flex.messaging.MessageBroker;
import flex.messaging.MessageClient;
import flex.messaging.MessageClientListener;
import flex.messaging.MessageException;
import flex.messaging.client.EndpointPushHandler;
import flex.messaging.client.FlexClient;
import flex.messaging.client.FlexClientNotSubscribedException;
import flex.messaging.client.FlushResult;
import flex.messaging.endpoints.WebSocketAMFEndpoint;
import flex.messaging.io.MessageIOConstants;
import flex.messaging.io.MessageSerializer;
import flex.messaging.io.SerializationContext;
import flex.messaging.io.amf.ActionContext;
import flex.messaging.io.amf.ActionMessage;
import flex.messaging.io.amf.MessageBody;
import flex.messaging.log.Log;
import flex.messaging.log.Logger;
import flex.messaging.messages.CommandMessage;
import flex.messaging.messages.Message;

/**
 * One WebSocket connection to a {@link WebSocketAMFEndpoint}: it services the client's requests and
 * pushes its messages. See the package documentation for the protocol.
 * <p>
 * Requests run on the endpoint's worker threads, up to <code>max-concurrent-requests</code> at a time,
 * so a slow call doesn't hold up the others. Everything sent to the client (responses, pushes, the
 * closing handshake) goes through one outbound queue that a single worker drains, because a WebSocket
 * allows only one message to be sent at a time.
 * </p>
 */
public class WebSocketConnection extends Endpoint implements EndpointPushHandler, FlexSessionListener, MessageClientListener {

    /** The target URI of every body in a push frame. */
    public static final String PUSH_TARGET_URI = "/onPush";

    /** The request a worker thread is servicing, for {@link SubscribeOrderFilter}. */
    private static final ThreadLocal<Request> currentRequest = new ThreadLocal<Request>();

    private final WebSocketAMFEndpoint endpoint;

    private final Logger log;

    private Session session;

    private WebSocketHandshake handshake;

    private HttpSession httpSession;

    private HttpFlexSession flexSession;

    private volatile FlexClient flexClient;

    private volatile boolean closed;

    /** Whether this connection holds httpSession (see SessionKeepAlive). */
    private boolean sessionHeld;

    /** Whether release() ran. */
    private boolean released;

    private ScheduledFuture<?> heartbeat;

    private final CopyOnWriteArrayList<MessageClient> messageClients = new CopyOnWriteArrayList<MessageClient>();

    // Inbound: requests waiting for a worker, and how many are being serviced.

    private final Object inboundLock = new Object();

    private final ArrayDeque<byte[]> queuedRequests = new ArrayDeque<byte[]>();

    private int runningRequests;

    // Outbound: byte[] responses, List<Message> pushes and the CloseReason that ends the connection.

    private final Object outboundLock = new Object();

    private final ArrayDeque<Object> outbound = new ArrayDeque<Object>();

    private boolean draining;

    /** Subscribe requests being serviced; their pushes wait in heldPushes until their responses are queued. */
    private int pushHolds;

    private final List<Message> heldPushes = new ArrayList<Message>();

    public WebSocketConnection(WebSocketAMFEndpoint endpoint) {
        this.endpoint = endpoint;
        this.log = Log.getLogger(WebSocketAMFEndpoint.LOG_CATEGORY);
    }

    //--------------------------------------------------------------------------
    //
    // WebSocket lifecycle
    //
    //--------------------------------------------------------------------------

    @Override
    public void onOpen(Session session, EndpointConfig config) {
        this.session = session;

        Map<String, Object> properties = config.getUserProperties();
        handshake = (WebSocketHandshake) properties.get(WebSocketConfigurator.HANDSHAKE);
        httpSession = (HttpSession) properties.get(WebSocketConfigurator.HTTP_SESSION);

        if (properties.containsKey(WebSocketConfigurator.FOREIGN_ORIGIN)) {
            if (Log.isWarn())
                log.warn("Endpoint with id '" + endpoint.getId() + "' refused a WebSocket connection from origin '"
                        + properties.get(WebSocketConfigurator.FOREIGN_ORIGIN) + "'; list it in allowed-origins to accept it.");

            closeNow(CloseCodes.VIOLATED_POLICY, "Origin not allowed");
            return;
        }

        if (!endpoint.isStarted()) {
            closeNow(CloseCodes.GOING_AWAY, "Endpoint stopped");
            return;
        }

        if (httpSession == null || !SessionKeepAlive.hold(httpSession)) {
            if (Log.isInfo())
                log.info("Endpoint with id '" + endpoint.getId() + "' refused a WebSocket connection without an HTTP session.");

            closeNow(CloseCodes.VIOLATED_POLICY, "No HTTP session");
            return;
        }

        sessionHeld = true;

        try {
            flexSession = endpoint.getFlexSession(httpSession);
        } catch (IllegalStateException invalidated) {
            closeNow(CloseCodes.VIOLATED_POLICY, "No HTTP session");
            return;
        } finally {
            FlexContext.clearThreadLocalObjects();
        }

        flexSession.addSessionDestroyedListener(this);

        session.setMaxBinaryMessageBufferSize(endpoint.getMaxMessageBytes());
        session.addMessageHandler(byte[].class, new MessageHandler.Whole<byte[]>() {
            @Override
            public void onMessage(byte[] request) {
                received(request);
            }
        });
        session.addMessageHandler(String.class, new MessageHandler.Whole<String>() {
            @Override
            public void onMessage(String text) {
                close(new CloseReason(CloseCodes.CANNOT_ACCEPT, "Binary AMF frames only"));
            }
        });

        endpoint.connectionOpened(this);

        if (Log.isDebug())
            log.debug("Endpoint with id '" + endpoint.getId() + "' opened WebSocket connection '" + session.getId()
                    + "' for FlexSession '" + flexSession.getId() + "'.");
    }

    @Override
    public void onClose(Session session, CloseReason closeReason) {
        if (Log.isDebug())
            log.debug("Endpoint with id '" + endpoint.getId() + "' closed WebSocket connection '" + session.getId()
                    + "': " + closeReason.getCloseCode() + " " + closeReason.getReasonPhrase());

        release();
    }

    @Override
    public void onError(Session session, Throwable error) {
        // Clients that vanish without a closing handshake show up here.
        if (error instanceof IOException) {
            if (Log.isDebug())
                log.debug("WebSocket connection '" + session.getId() + "' failed: " + error);
        } else if (Log.isError()) {
            log.error("WebSocket connection '" + session.getId() + "' failed.", error);
        }
    }

    //--------------------------------------------------------------------------
    //
    // Requests
    //
    //--------------------------------------------------------------------------

    private void received(byte[] request) {
        if (closed)
            return;

        synchronized (inboundLock) {
            if (runningRequests >= endpoint.getMaxConcurrentRequests()) {
                if (queuedRequests.size() < endpoint.getMaxQueuedRequests()) {
                    queuedRequests.add(request);
                    return;
                }

                request = null;
            } else {
                runningRequests++;
            }
        }

        if (request == null) {
            if (Log.isWarn())
                log.warn("WebSocket connection '" + session.getId() + "' sent more than "
                        + endpoint.getMaxQueuedRequests() + " requests ahead of their responses; closing it.");

            close(new CloseReason(CloseCodes.TRY_AGAIN_LATER, "Too many requests"));
            return;
        }

        final byte[] first = request;
        execute(new Runnable() {
            @Override
            public void run() {
                serviceRequests(first);
            }
        });
    }

    /** Services the request, then any queued behind it, on this worker thread. */
    private void serviceRequests(byte[] request) {
        while (request != null) {
            service(request);

            synchronized (inboundLock) {
                request = closed ? null : queuedRequests.poll();

                if (request == null)
                    runningRequests--;
            }
        }
    }

    private void service(byte[] frame) {
        MessageBroker broker = endpoint.getMessageBroker();
        Request request = new Request(this);

        try {
            FlexContext.setThreadLocalObjects(flexClient, flexSession, broker);
            FlexContext.setThreadLocalWebSocketHandshake(handshake);
            endpoint.setThreadLocals();
            currentRequest.set(request);

            ActionContext context = new ActionContext();
            context.setRecordMessageSizes(endpoint.isRecordMessageSizes());
            context.setRecordMessageTimes(endpoint.isRecordMessageTimes());
            context.setRequestInput(new ByteArrayInputStream(frame), frame.length);

            endpoint.getFilterChain().invoke(context);
            endpoint.countBytes(context);

            ByteArrayOutputStream response = context.getResponseOutput();

            if (context.getStatus() == MessageIOConstants.STATUS_NOTAMF || response == null) {
                close(new CloseReason(CloseCodes.CANNOT_ACCEPT, "Not an AMF message"));
                return;
            }

            enqueue(response.toByteArray());
            bind(FlexContext.getFlexClient());
        } catch (IOException e) {
            if (Log.isInfo())
                log.info("WebSocket connection '" + session.getId() + "' could not read a request: " + e.getMessage());
        } catch (Throwable t) {
            if (Log.isError())
                log.error("WebSocket connection '" + session.getId() + "' failed to service a request.", t);
        } finally {
            if (request.holdsPushes)
                releasePushes();

            request.finished = true;

            if (request.closeAfterResponse)
                close(request.disconnectChannel);

            currentRequest.remove();
            endpoint.clearThreadLocals();
            FlexContext.clearThreadLocalObjects();
        }
    }

    /**
     * Makes this connection the push handler of the FlexClient its first request identified.
     */
    private void bind(FlexClient client) {
        if (client == null || closed)
            return;

        synchronized (this) {
            if (flexClient != null) {
                if (flexClient != client && Log.isWarn())
                    log.warn("WebSocket connection '" + session.getId() + "' belongs to FlexClient '" + flexClient.getId()
                            + "' but received a request from FlexClient '" + client.getId() + "'; it keeps pushing to the first.");
                return;
            }

            // A reconnecting client may come back before its old connection is noticed to be gone.
            EndpointPushHandler previous = client.getEndpointPushHandler(endpoint.getId());
            if (previous != null) {
                client.unregisterEndpointPushHandler(previous, endpoint.getId());
                previous.close(false);
            }

            try {
                client.registerEndpointPushHandler(this, endpoint.getId());
            } catch (MessageException alreadyRegistered) {
                if (Log.isWarn())
                    log.warn("WebSocket connection '" + session.getId() + "' could not take over pushing for FlexClient '"
                            + client.getId() + "': " + alreadyRegistered.getMessage());
                return;
            }

            flexClient = client;
        }

        // Deliver what was queued while the client had no connection; nothing was if it has no subscriptions here.
        FlushResult backlog;

        try {
            backlog = client.poll(endpoint.getId());
        } catch (FlexClientNotSubscribedException notSubscribed) {
            return;
        }

        if (backlog != null && backlog.getMessages() != null && !backlog.getMessages().isEmpty())
            pushMessages(backlog.getMessages());
    }

    private void holdPushes() {
        synchronized (outboundLock) {
            pushHolds++;
        }
    }

    private void releasePushes() {
        synchronized (outboundLock) {
            if (--pushHolds > 0 || heldPushes.isEmpty())
                return;

            List<Message> released = new ArrayList<Message>(heldPushes);
            heldPushes.clear();
            enqueueLocked(released);
        }
    }

    //--------------------------------------------------------------------------
    //
    // EndpointPushHandler
    //
    //--------------------------------------------------------------------------

    /**
     * Queues messages for the client. Called with the FlexClient locked, so it never blocks.
     */
    @Override
    public void pushMessages(List<Message> messagesToPush) {
        if (messagesToPush == null || messagesToPush.isEmpty())
            return;

        synchronized (outboundLock) {
            if (pushHolds > 0)
                heldPushes.addAll(messagesToPush);
            else
                enqueueLocked(new ArrayList<Message>(messagesToPush));
        }
    }

    @Override
    public void close() {
        close(false);
    }

    /**
     * Closes the connection once everything queued for it is sent.
     *
     * @param disconnectChannel Whether to tell the client's channel it was disconnected, so it doesn't reconnect.
     */
    @Override
    public void close(boolean disconnectChannel) {
        // A logout over this connection ends its session and FlexClient; the response goes out first.
        Request request = currentRequest.get();
        if (request != null && request.connection == this && !request.finished) {
            request.closeAfterResponse = true;
            request.disconnectChannel |= disconnectChannel;
            return;
        }

        if (disconnectChannel) {
            List<Message> disconnect = new ArrayList<Message>(1);
            disconnect.add(new CommandMessage(CommandMessage.DISCONNECT_OPERATION));

            synchronized (outboundLock) {
                enqueueLocked(disconnect);
            }
        }

        close(new CloseReason(CloseCodes.NORMAL_CLOSURE, null));
    }

    @Override
    public void registerMessageClient(MessageClient messageClient) {
        if (messageClient != null && messageClients.addIfAbsent(messageClient))
            messageClient.addMessageClientDestroyedListener(this);
    }

    @Override
    public void unregisterMessageClient(MessageClient messageClient) {
        if (messageClient != null) {
            messageClient.removeMessageClientDestroyedListener(this);
            messageClients.remove(messageClient);
        }
    }

    @Override
    public void messageClientCreated(MessageClient messageClient) {
    }

    @Override
    public void messageClientDestroyed(MessageClient messageClient) {
        unregisterMessageClient(messageClient);
    }

    @Override
    public void sessionCreated(FlexSession session) {
    }

    @Override
    public void sessionDestroyed(FlexSession session) {
        if (Log.isInfo())
            log.info("Endpoint with id '" + endpoint.getId() + "' is closing WebSocket connection '" + this.session.getId()
                    + "' since its session has been destroyed.");

        close(true);
    }

    //--------------------------------------------------------------------------
    //
    // Outbound
    //
    //--------------------------------------------------------------------------

    /** Sends a WebSocket ping, so proxies don't drop the idle connection. */
    public void ping() {
        if (closed || session == null || !session.isOpen())
            return;

        try {
            session.getAsyncRemote().sendPing(ByteBuffer.allocate(0));
        } catch (IOException | IllegalStateException e) {
            if (Log.isDebug())
                log.debug("WebSocket connection '" + session.getId() + "' could not be pinged: " + e);
        }
    }

    /**
     * Sends whatever was queued, then closes the connection.
     *
     * @param reason Why the connection closes.
     */
    public void close(CloseReason reason) {
        synchronized (outboundLock) {
            if (closed)
                return;

            closed = true;
            outbound.add(reason);
            startDrain();
        }
    }

    public String getId() {
        return session != null ? session.getId() : null;
    }

    public FlexClient getFlexClient() {
        return flexClient;
    }

    public void setHeartbeat(ScheduledFuture<?> heartbeat) {
        this.heartbeat = heartbeat;
    }

    private void enqueue(byte[] response) {
        synchronized (outboundLock) {
            enqueueLocked(response);
        }
    }

    private void enqueueLocked(Object item) {
        if (closed)
            return;

        if (outbound.size() >= endpoint.getMaxPendingOutboundFrames()) {
            if (Log.isWarn())
                log.warn("WebSocket connection '" + session.getId() + "' fell more than "
                        + endpoint.getMaxPendingOutboundFrames() + " frames behind; closing it.");

            closed = true;
            outbound.clear();
            outbound.add(new CloseReason(CloseCodes.TRY_AGAIN_LATER, "Too far behind"));
        } else {
            outbound.add(item);
        }

        startDrain();
    }

    private void startDrain() {
        if (draining)
            return;

        draining = true;
        execute(new Runnable() {
            @Override
            public void run() {
                drain();
            }
        });
    }

    @SuppressWarnings("unchecked")
    private void drain() {
        while (true) {
            Object item;

            synchronized (outboundLock) {
                item = outbound.poll();

                if (item == null) {
                    draining = false;
                    return;
                }
            }

            if (item instanceof CloseReason) {
                closeNow((CloseReason) item);
                continue;
            }

            byte[] frame = item instanceof byte[] ? (byte[]) item : serializePushes((List<Message>) item);

            if (frame != null && !send(frame)) {
                synchronized (outboundLock) {
                    closed = true;
                    outbound.clear();
                    draining = false;
                }

                closeNow(new CloseReason(CloseCodes.GOING_AWAY, "Send failed"));
                return;
            }
        }
    }

    private boolean send(byte[] frame) {
        if (session == null || !session.isOpen())
            return false;

        try {
            session.getAsyncRemote().sendBinary(ByteBuffer.wrap(frame)).get(endpoint.getSendTimeoutMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (ExecutionException | TimeoutException | IllegalStateException e) {
            if (Log.isInfo())
                log.info("WebSocket connection '" + session.getId() + "' could not send a frame: " + e);
            return false;
        }
    }

    private byte[] serializePushes(List<Message> messages) {
        try {
            FlexContext.setThreadLocalObjects(flexClient, flexSession, endpoint.getMessageBroker());
            endpoint.setThreadLocals();

            ActionMessage frame = new ActionMessage();
            frame.setVersion(MessageIOConstants.AMF3);

            for (Message message : messages)
                frame.addBody(new MessageBody(PUSH_TARGET_URI, null, endpoint.preparePush(message)));

            SerializationContext context = SerializationContext.getSerializationContext();
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            MessageSerializer serializer = context.newMessageSerializer();
            serializer.initialize(context, out, null);
            serializer.writeMessage(frame);

            endpoint.countPushes(messages.size());
            return out.toByteArray();
        } catch (Throwable t) {
            if (Log.isError())
                log.error("WebSocket connection '" + session.getId() + "' failed to serialize " + messages.size() + " pushed messages.", t);
            return null;
        } finally {
            endpoint.clearThreadLocals();
            FlexContext.clearThreadLocalObjects();
        }
    }

    private void execute(Runnable task) {
        try {
            endpoint.execute(task);
        } catch (RejectedExecutionException stopping) {
            closeNow(CloseCodes.GOING_AWAY, "Endpoint stopped");
        }
    }

    private void closeNow(CloseCodes code, String reason) {
        closeNow(new CloseReason(code, reason));
    }

    private void closeNow(CloseReason reason) {
        closed = true;

        try {
            if (session != null && session.isOpen())
                session.close(reason);
        } catch (IOException | IllegalStateException e) {
            if (Log.isDebug())
                log.debug("WebSocket connection '" + session.getId() + "' did not close cleanly: " + e);
        }

        // Containers call onClose for connections they had opened; this covers the ones refused in onOpen.
        release();
    }

    /** Lets go of the client, the session and the endpoint. Safe to call more than once. */
    private void release() {
        synchronized (this) {
            if (released)
                return;

            released = true;
            closed = true;

            if (heartbeat != null) {
                heartbeat.cancel(false);
                heartbeat = null;
            }

            FlexClient client = flexClient;
            if (client != null)
                client.unregisterEndpointPushHandler(this, endpoint.getId());

            if (endpoint.isInvalidateMessageClientOnClose()) {
                for (MessageClient messageClient : messageClients)
                    messageClient.invalidate();
            }

            if (flexSession != null)
                flexSession.removeSessionDestroyedListener(this);

            if (sessionHeld)
                SessionKeepAlive.release(httpSession);

            sessionHeld = false;
            endpoint.connectionClosed(this);
        }

        synchronized (inboundLock) {
            queuedRequests.clear();
        }
    }

    //--------------------------------------------------------------------------
    //
    // Subscribe ordering
    //
    //--------------------------------------------------------------------------

    /** A request being serviced on a worker thread. */
    static final class Request {

        final WebSocketConnection connection;

        boolean holdsPushes;

        boolean closeAfterResponse;

        boolean disconnectChannel;

        boolean finished;

        Request(WebSocketConnection connection) {
            this.connection = connection;
        }
    }

    /**
     * Holds the connection's pushes while the current request subscribes, until its response is queued.
     * Clients route pushes by the subscription's clientId, which they learn from that response; a push
     * that overtook it would be dropped.
     */
    static void holdPushesForCurrentRequest() {
        Request request = currentRequest.get();

        if (request != null && !request.holdsPushes) {
            request.holdsPushes = true;
            request.connection.holdPushes();
        }
    }
}
