package yggdrasil.muninn;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Muninn's independent view of Bifrost's provenance manifest.json. Bifrost
 * writes 7 fields; muninn re-parses only the 5 it governs on and drops the
 * rest via {@code @JsonIgnoreProperties} (zero shared code with the producer).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record MuninnManifest(String kind, String ref, String version, String defRef, String contentSha256) {

    /** Bifrost's manifest kind; a manifest without one is a recipe's. */
    public String kindOrDefault() {
        return kind == null || kind.isBlank() ? "recipe-setpoints" : kind;
    }
}
