package ru.arman;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class AccountBalanceServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(AccountBalanceServiceApplication.class, args);
    }
}
