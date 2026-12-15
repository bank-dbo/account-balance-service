package ru.arman.account.messaging.event;

import java.util.UUID;

public interface AccountStateEvent {
    UUID eventId();
    UUID accountId();
    long version();
}
