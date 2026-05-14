package com.nvs.aps.webapp.rest.api.controller;

import com.nvs.aps.webapp.rest.api.config.ConnectorConfigBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.yaml.snakeyaml.Yaml;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping(value = "/aps/v1/connectors")
public class ConnectorConfigController {

    @Autowired
    private ConnectorConfigBean connectorConfigBean;

    @PostMapping(value = "/config", consumes = MediaType.TEXT_PLAIN_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    @ResponseBody
    public Map<String, Object> loadConnectorConfig(@RequestBody String body) {
        Yaml yaml = new Yaml();
        Map<String, Object> config = yaml.load(body);
        String loadTimestamp = Instant.now().toString();

        connectorConfigBean.setConfig(config);
        connectorConfigBean.setLoadTimestamp(loadTimestamp);

        Map<String, Object> response = new HashMap<>();
        response.put("connectorId", config.get("connectorId"));
        response.put("loadTimestamp", loadTimestamp);
        return response;
    }
}
