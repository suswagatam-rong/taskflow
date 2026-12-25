package dev.swgtm.taskflow.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.web.SecurityFilterChain;

/**
 * Temporary permissive security configuration for Milestones 2–4.
 * <p>
 * Spring Security locks down all endpoints by default when on the classpath.
 * In Milestone 5, we will replace this with API Key / JWT authentication and
 * CLIENT vs. ADMIN role-based authorization.
 */
@Configuration
public class SecurityConfig {

    @Bean
    public SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
        return http
                .csrf(csrf -> csrf.disable())
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/api/**", "/actuator/**").permitAll()
                        .anyRequest().authenticated())
                .build();
    }
}
