package ru.arman.account.config;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import ru.arman.account.grpc.v1.AccountBalanceSyncServiceGrpc;

@Configuration
public class AbsGrpcClientConfiguration {

    @Bean(destroyMethod = "shutdownNow")
    public ManagedChannel absManagedChannel(
            @Value("${app.abs.grpc.host:localhost}") String host,
            @Value("${app.abs.grpc.port:9091}") int port
    ) {
        return ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
    }

    @Bean
    public AccountBalanceSyncServiceGrpc.AccountBalanceSyncServiceBlockingStub accountBalanceSyncStub(
            ManagedChannel absManagedChannel
    ) {
        return AccountBalanceSyncServiceGrpc.newBlockingStub(absManagedChannel);
    }
}
