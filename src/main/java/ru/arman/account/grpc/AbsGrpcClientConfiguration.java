package ru.arman.account.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.Semaphore;

@Configuration
public class AbsGrpcClientConfiguration {

    @Bean(destroyMethod = "shutdown")
    public ManagedChannel absManagedChannel(
            @Value("${app.abs.grpc.host}") String host,
            @Value("${app.abs.grpc.port}") int port,
            @Value("${app.abs.grpc.plaintext}") boolean plaintext
    ) {
        ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forAddress(host, port);
        if (plaintext) {
            builder.usePlaintext();
        } else {
            builder.useTransportSecurity();
        }
        return builder.build();
    }

    @Bean
    public Semaphore absGrpcCallLimiter(
            @Value("${app.abs.grpc.max-concurrent-calls}") int maxConcurrentCalls
    ) {
        if (maxConcurrentCalls < 1) {
            throw new IllegalArgumentException("ABS gRPC max concurrent calls must be positive");
        }
        return new Semaphore(maxConcurrentCalls);
    }

    @Bean
    public AccountStateLookupServiceGrpc.AccountStateLookupServiceBlockingStub accountStateLookupBlockingStub(
            ManagedChannel absManagedChannel
    ) {
        return AccountStateLookupServiceGrpc.newBlockingStub(absManagedChannel);
    }
}
