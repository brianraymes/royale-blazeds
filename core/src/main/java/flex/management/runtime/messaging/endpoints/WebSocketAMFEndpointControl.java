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

import java.util.Date;

import flex.management.BaseControl;
import flex.management.runtime.AdminConsoleTypes;
import flex.messaging.endpoints.WebSocketAMFEndpoint;

/**
 * The <code>WebSocketAMFEndpointControl</code> class is the MBean implementation
 * for monitoring and managing a <code>WebSocketAMFEndpoint</code> at runtime.
 */
public class WebSocketAMFEndpointControl extends EndpointControl implements WebSocketAMFEndpointControlMBean {
    private static final String TYPE = "WebSocketAMFEndpoint";

    private int pushCount;

    private Date lastPushTimestamp;

    /**
     * Constructs a <code>WebSocketAMFEndpointControl</code>, assigning managed message
     * endpoint and parent MBean.
     *
     * @param endpoint The <code>WebSocketAMFEndpoint</code> managed by this MBean.
     * @param parent   The parent MBean in the management hierarchy.
     */
    public WebSocketAMFEndpointControl(WebSocketAMFEndpoint endpoint, BaseControl parent) {
        super(endpoint, parent);
    }

    @Override
    protected void onRegistrationComplete() {
        super.onRegistrationComplete();

        String name = getObjectName().getCanonicalName();
        String[] pollables = {"ConnectionCount", "LastPushTimestamp", "PushCount"};
        getRegistrar().registerObjects(AdminConsoleTypes.ENDPOINT_POLLABLE, name, pollables);
    }

    public String getType() {
        return TYPE;
    }

    public Integer getConnectionCount() {
        return ((WebSocketAMFEndpoint) endpoint).getConnectionCount();
    }

    public synchronized Integer getPushCount() {
        return pushCount;
    }

    public synchronized void resetPushCount() {
        pushCount = 0;
        lastPushTimestamp = null;
    }

    /**
     * Counts messages pushed to a client.
     *
     * @param count How many were pushed.
     */
    public synchronized void addToPushCount(int count) {
        pushCount += count;
        lastPushTimestamp = new Date();
    }

    public synchronized Date getLastPushTimestamp() {
        return lastPushTimestamp;
    }
}
