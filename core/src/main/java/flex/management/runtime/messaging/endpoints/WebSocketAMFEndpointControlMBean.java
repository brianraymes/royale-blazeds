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
package flex.management.runtime.messaging.endpoints;

import java.io.IOException;
import java.util.Date;

/**
 * Defines the runtime monitoring and management interface for managed WebSocket AMF endpoints.
 */
public interface WebSocketAMFEndpointControlMBean extends EndpointControlMBean {
    /**
     * Returns the number of open WebSocket connections.
     *
     * @return The number of open WebSocket connections.
     * @throws IOException Throws IOException.
     */
    Integer getConnectionCount() throws IOException;

    /**
     * Returns the number of messages pushed to clients.
     *
     * @return The number of messages pushed to clients.
     * @throws IOException Throws IOException.
     */
    Integer getPushCount() throws IOException;

    /**
     * Resets the count of pushed messages.
     *
     * @throws IOException Throws IOException.
     */
    void resetPushCount() throws IOException;

    /**
     * Returns when the last message was pushed.
     *
     * @return When the last message was pushed, or null.
     * @throws IOException Throws IOException.
     */
    Date getLastPushTimestamp() throws IOException;
}
