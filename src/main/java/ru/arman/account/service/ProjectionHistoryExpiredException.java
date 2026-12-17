package ru.arman.account.service;

public class ProjectionHistoryExpiredException extends IllegalStateException {
    public ProjectionHistoryExpiredException(String message) {
        super(message);
    }
}
