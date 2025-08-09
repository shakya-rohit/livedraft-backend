package com.livedraft.websocket;

import org.springframework.stereotype.Component;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

@Component
public class DocumentWebSocketHandler extends TextWebSocketHandler {

    private final Set<WebSocketSession> sessions = Collections.synchronizedSet(new HashSet<>());
    private final ConcurrentHashMap<String, String> userNames = new ConcurrentHashMap<>();

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        sessions.add(session);
        userNames.put(session.getId(), "Anonymous");  // default username
        System.out.println("New session connected: " + session.getId());
        broadcastUserPresence();
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
        String payload = message.getPayload();

        if (payload.startsWith("username:")) {
            String username = payload.substring("username:".length()).trim();
            if (!username.isEmpty()) {
                userNames.put(session.getId(), username);
                broadcastUserPresence();
            }
        } else if (payload.equals("typing")) {
        	String typingUser = userNames.get(session.getId());
            if (typingUser == null) typingUser = "Anonymous";

            String typingMessage = "typing:" + typingUser;

            synchronized (sessions) {
                for (WebSocketSession s : sessions) {
                    if (s.isOpen() && !s.getId().equals(session.getId())) {
                        s.sendMessage(new TextMessage(typingMessage));
                    }
                }
            }
        } else {
            // Broadcast document update
            synchronized (sessions) {
                for (WebSocketSession s : sessions) {
                    if (s.isOpen() && !s.getId().equals(session.getId())) {
                        s.sendMessage(message);
                    }
                }
            }
        }
    }


    @Override
    public void afterConnectionClosed(WebSocketSession session, org.springframework.web.socket.CloseStatus status) throws Exception {
        sessions.remove(session);
        userNames.remove(session.getId());
        System.out.println("Session closed: " + session.getId());
        broadcastUserPresence();
    }

    private void broadcastUserPresence() throws IOException {
        String presenceMessage = "users:" + userNames.values().stream()
                .collect(Collectors.joining(","));
        synchronized (sessions) {
            for (WebSocketSession s : sessions) {
                if (s.isOpen()) {
                    s.sendMessage(new TextMessage(presenceMessage));
                }
            }
        }
    }
}