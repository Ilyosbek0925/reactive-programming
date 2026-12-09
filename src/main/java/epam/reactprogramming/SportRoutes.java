package epam.reactprogramming;

import java.util.Map;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;

import static org.springframework.web.reactive.function.server.RouterFunctions.route;

@Configuration
public class SportRoutes {

    private static final int MAX_NAME_LENGTH = 255;

    @Bean
    RouterFunction<ServerResponse> sportRouter(SportRepository repository) {
        return route()
                .POST("/api/v1/sport/{sportname}", request -> {
                    String name = request.pathVariable("sportname").trim();
                    if (name.isEmpty() || name.length() > MAX_NAME_LENGTH) {
                        return ServerResponse.badRequest().bodyValue(Map.of("error", "Invalid sport name"));
                    }
                    return repository.save(new Sport(null, name))
                            .flatMap(sport -> ServerResponse.status(201)
                                    .contentType(MediaType.APPLICATION_JSON).bodyValue(sport))
                            .onErrorResume(DuplicateKeyException.class, exception -> ServerResponse.status(409)
                                    .bodyValue(Map.of("error", "Sport already exists")));
                })
                .GET("/api/v1/sport", request -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(repository.searchByName(request.queryParam("q").orElse("")), Sport.class))
                .build();
    }
}