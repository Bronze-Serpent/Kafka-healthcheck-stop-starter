package com.barabanov;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;


@SpringBootApplication
public class HealthCheckApplicationRunner {

    static void main(String[] args) {
        SpringApplication.run(HealthCheckApplicationRunner.class, args);
    }
}
