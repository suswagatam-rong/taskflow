package dev.swgtm.taskflow.worker;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Maps job type strings to their registered Spring {@link JobHandler} beans.
 * <p>
 * Adding a new job type only requires creating a new {@code @Component}
 * implementing {@link JobHandler}.
 */
@Component
public class JobHandlerRegistry {

    private final Map<String, JobHandler> handlersByType;

    public JobHandlerRegistry(List<JobHandler> handlers) {
        this.handlersByType = handlers.stream()
                .collect(Collectors.toUnmodifiableMap(JobHandler::jobType, Function.identity()));
    }

    public Optional<JobHandler> findHandler(String jobType) {
        return Optional.ofNullable(handlersByType.get(jobType));
    }
}
