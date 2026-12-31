package io.channelsim;

import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** The channel's settlement API as seen by the merchant: download a day's file, ask for the ready marker. */
@RestController
@RequestMapping("/channel/settlements")
public class SettlementController {

    private final SettlementStore settlements;
    private final SimProperties properties;

    public SettlementController(SettlementStore settlements, SimProperties properties) {
        this.settlements = settlements;
        this.properties = properties;
    }

    @GetMapping(value = "/{channel}/{day}/file", produces = MediaType.TEXT_PLAIN_VALUE)
    public ResponseEntity<String> file(@PathVariable String channel, @PathVariable LocalDate day) {
        // With scenario control on, a file exists only once a drill generated it.
        String file = settlements.file(channel, day, !properties.control().enabled());
        if (file == null) {
            return ResponseEntity.status(404).contentType(MediaType.TEXT_PLAIN).body("FILE_NOT_AVAILABLE");
        }
        return ResponseEntity.ok().contentType(MediaType.TEXT_PLAIN).body(file);
    }

    @GetMapping("/{channel}/{day}/ready")
    public Map<String, Object> ready(@PathVariable String channel, @PathVariable LocalDate day) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", channel);
        body.put("settlementDay", day.toString());
        body.put("ready", settlements.isReady(channel, day, !properties.control().enabled()));
        return body;
    }
}
