package com.barabanov.starters.switchRunningType.managers.kafka;

import lombok.RequiredArgsConstructor;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;


@RequiredArgsConstructor
public class IdHolder<T> {

    private final Set<T> ids = ConcurrentHashMap.newKeySet();


    public IdHolder<T> add(T id) {
        if (id != null)
            ids.add(id);

        return this;
    }


    public boolean contains(T id) {
        if (id == null)
            return false;

        return ids.contains(id);
    }


    public void remove(T id) {
        if (id == null)
            return;

        ids.remove(id);
    }


    public boolean isEmpty() {
        return ids.isEmpty();
    }

}
