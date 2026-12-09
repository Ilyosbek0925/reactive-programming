package epam.reactprogramming;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;

@SpringBootTest
class ReactProgrammingApplicationTests {

    @Autowired
    private SportRepository repository;

    @Autowired
    private RouterFunction<ServerResponse> router;

    private WebTestClient client;

    @BeforeEach
    void setUp() {
        repository.deleteAll().block();
        client = WebTestClient.bindToRouterFunction(router).build();
    }

    @Test
    void contextLoads() {
    }

    @Test
    void createsSearchesAndRejectsDuplicateSports() {
        client.post().uri("/api/v1/sport/Tennis").exchange()
                .expectStatus().isCreated()
                .expectBody().jsonPath("$.id").isNumber().jsonPath("$.name").isEqualTo("Tennis");
        client.post().uri("/api/v1/sport/Tennis").exchange().expectStatus().isEqualTo(409);
        client.post().uri("/api/v1/sport/Football").exchange().expectStatus().isCreated();

        client.get().uri("/api/v1/sport?q=ENN").exchange()
                .expectStatus().isOk()
                .expectBody().jsonPath("$.length()").isEqualTo(1)
                .jsonPath("$[0].name").isEqualTo("Tennis");
        client.get().uri("/api/v1/sport").exchange()
                .expectStatus().isOk().expectBody().jsonPath("$.length()").isEqualTo(2);
    }

    @Test
    void rejectsNamesThatExceedDatabaseLimit() {
        client.post().uri("/api/v1/sport/" + "a".repeat(256)).exchange()
                .expectStatus().isBadRequest();
    }
}
