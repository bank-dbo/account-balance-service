package ru.arman.account.grpc;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AbsGrpcClientConfiguration {

    @Bean(destroyMethod = "shutdownNow")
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
    public AccountStateLookupServiceGrpc.AccountStateLookupServiceBlockingStub accountStateLookupBlockingStub(
            ManagedChannel absManagedChannel
    ) {
        return AccountStateLookupServiceGrpc.newBlockingStub(absManagedChannel);
    }
}
