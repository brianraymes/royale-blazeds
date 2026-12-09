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

import flex.messaging.FlexContext;
import flex.messaging.MessageException;

/**
 * A remoting destination for the WebSocket tests.
 */
public class EchoService {

    static final long SLOW_MILLIS = 1500;

    public String echo(String text) {
        return text;
    }

    public String echoSlowly(String text) throws InterruptedException {
        Thread.sleep(SLOW_MILLIS);
        return text;
    }

    public String fail(String why) {
        throw new MessageException(why);
    }

    /** Ends the caller's session, as a logout does. */
    public void endSession() {
        FlexContext.getFlexSession().invalidate();
    }

    /** Tells which request header the call saw through its WebSocket handshake. */
    public String header(String name) {
        return FlexContext.getHttpRequest() == null ? FlexContext.getWebSocketHandshake().getHeader(name) : "over HTTP";
    }
}
