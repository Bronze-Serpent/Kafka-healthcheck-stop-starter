package com.barabanov.starters.switchRunningType.managers;

import com.barabanov.starters.switchRunningType.HealthClient;
import com.barabanov.starters.switchRunningType.RunningType;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static com.barabanov.starters.switchRunningType.RunningType.CONNECTED;
import static com.barabanov.starters.switchRunningType.RunningType.DETACHED;


@Slf4j
@RequiredArgsConstructor
public class ServiceManager {

    private final List<ResourceManager> resourceManagers;
    private final HealthClient healthClient;
    private final Integer differentTypeRequestBorder;
    private final AtomicInteger differentTypeRequestCount = new AtomicInteger();

    private RunningType currentRunningType;


    public RunningType syncApplicationRunningType() {
        RunningType targetRunningType = healthClient.isHealthEndpointAvailable()
                ? CONNECTED
                : DETACHED;

        if (targetRunningType != this.currentRunningType) {

            int differentTypeRequests = differentTypeRequestCount.incrementAndGet();

            if (differentTypeRequests >= differentTypeRequestBorder) {
                log.warn("Достигнут порог health запросов. Режим подключения приложения меняется с {} на {}", currentRunningType, targetRunningType);
                this.currentRunningType = targetRunningType;
                differentTypeRequestCount.set(0);
            }
        }

        for (ResourceManager resourceManager : resourceManagers)
            resourceManager.syncRunningType(this.currentRunningType);

        return this.currentRunningType;
    }

}
