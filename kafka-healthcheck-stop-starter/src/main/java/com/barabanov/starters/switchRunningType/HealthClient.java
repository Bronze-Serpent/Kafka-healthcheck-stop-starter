package com.barabanov.starters.switchRunningType;

import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.logging.StandardStackTracePrinter;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;


@Slf4j
public class HealthClient implements AutoCloseable {

    private final HttpClient httpClient;
    private final HttpRequest httpHealthRequest;


    public HealthClient(HttpClient httpClient, URI healthEndpointUrl, Duration healthReadDuration) {
        this.httpClient = httpClient;
        this.httpHealthRequest = HttpRequest.newBuilder()
                .GET()
                .uri(healthEndpointUrl)
                .timeout(healthReadDuration)
                .build();
    }


    public boolean isHealthEndpointAvailable() {
        try {
            HttpResponse<String> healthEndpointResponse = httpClient.send(this.httpHealthRequest, HttpResponse.BodyHandlers.ofString());
            log.debug("Ответ от health endpoint: {}", healthEndpointResponse);

            return healthEndpointResponse.statusCode() / 100 == 2;
        } catch (Exception e) {

            log.debug("Ошибка при обращении к health endpoint", e);
            return false;
        }
    }


    @Override
    public void close() {
        httpClient.close();
    }
}
