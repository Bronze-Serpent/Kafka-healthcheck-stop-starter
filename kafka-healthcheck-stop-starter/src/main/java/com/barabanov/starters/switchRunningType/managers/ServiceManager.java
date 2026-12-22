package com.barabanov.starters.switchRunningType.managers;

import com.barabanov.starters.switchRunningType.HealthClient;
import com.barabanov.starters.switchRunningType.RunningType;
import lombok.extern.slf4j.Slf4j;

import java.util.List;

import static com.barabanov.starters.switchRunningType.RunningType.CONNECTED;
import static com.barabanov.starters.switchRunningType.RunningType.DETACHED;


@Slf4j
public class ServiceManager {

    private final List<ResourceManager> resourceManagers;
    private final HealthClient healthClient;
    private final Integer differentTypeRequestBorder;
    private Integer differentTypeRequestCount;

    private RunningType currentRunningType;

    public ServiceManager(List<ResourceManager> resourceManagers, HealthClient healthClient, int differentTypeRequestBorder, RunningType initServiceRunningType) {
        this.resourceManagers = resourceManagers;
        this.healthClient = healthClient;
        this.differentTypeRequestBorder = differentTypeRequestBorder;
        this.differentTypeRequestCount = 0;
        this.currentRunningType = initServiceRunningType;
    }


    public RunningType syncApplicationRunningType() {
        RunningType targetRunningType = healthClient.isHealthEndpointAvailable()
                ? CONNECTED
                : DETACHED;

        if (targetRunningType != this.currentRunningType) {

            if (++differentTypeRequestCount >= differentTypeRequestBorder) {
                log.warn("Достигнут порог health запросов. Режим подключения приложения меняется с {} на {}", currentRunningType, targetRunningType);
                this.currentRunningType = targetRunningType;
                differentTypeRequestCount = 0;
            }
        }

        for (ResourceManager resourceManager : resourceManagers)
            resourceManager.syncRunningType(this.currentRunningType);

        return this.currentRunningType;
    }

}
