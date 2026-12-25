package dev.swgtm.taskflow.api.dto;

import java.time.Instant;
import java.util.Map;

/**
 * Request payload for submitting a new job via {@code POST /api/jobs}.
 *
 * @param type           Job handler type (e.g. "SEND_EMAIL")
 * @param payload        Arbitrary JSON object containing job parameters
 * @param idempotencyKey Optional client token to prevent duplicate submissions
 * @param runAt          Optional future execution timestamp (defaults to now)
 */
public record SubmitJobRequest(
        String type,
        Map<String, Object> payload,
        String idempotencyKey,
        Instant runAt
) {}
