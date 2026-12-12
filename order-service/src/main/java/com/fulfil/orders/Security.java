package com.fulfil.orders;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.security.web.SecurityFilterChain;

@Configuration
class Security {
    @Bean
    SecurityFilterChain chain(HttpSecurity http, @Value("${fulfil.jwks}") String jwks,
                              @Value("${fulfil.issuer}") String issuer) throws Exception {
        var decoder = NimbusJwtDecoder.withJwkSetUri(jwks).build();
        decoder.setJwtValidator(JwtValidators.createDefaultWithIssuer(issuer));
        return http.csrf(csrf -> csrf.disable())
            .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .authorizeHttpRequests(a -> a
                .requestMatchers("/actuator/health", "/error").permitAll()
                .requestMatchers("/admin/dlq", "/actuator/prometheus").hasRole("ADMIN")
                .requestMatchers("/orders").hasAnyRole("CUSTOMER", "ADMIN")
                .anyRequest().denyAll())
            .oauth2ResourceServer(r -> r.jwt(j -> j.decoder(decoder).jwtAuthenticationConverter(jwt -> {
                Map<String,Object> realm = jwt.getClaimAsMap("realm_access");
                Object roles = realm == null ? null : realm.get("roles");
                var granted = roles instanceof Collection<?> list
                    ? list.stream().map(Object::toString).map(SimpleGrantedAuthority::new).toList()
                    : List.<SimpleGrantedAuthority>of();
                return new JwtAuthenticationToken(jwt, granted);
            }))).build();
    }
}
