package com.nvs.aps.webapp.rest.api.config;

import org.springframework.stereotype.Component;
import java.util.Map;

@Component
public class ConnectorConfigBean {

    private Map<String, Object> config;
    private String loadTimestamp;

    public Map<String, Object> getConfig() {
        return config;
    }

    public void setConfig(Map<String, Object> config) {
        this.config = config;
    }

    public String getLoadTimestamp() {
        return loadTimestamp;
    }

    public void setLoadTimestamp(String loadTimestamp) {
        this.loadTimestamp = loadTimestamp;
    }
}
