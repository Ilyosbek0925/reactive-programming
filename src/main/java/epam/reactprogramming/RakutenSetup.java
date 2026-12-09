package epam.reactprogramming;

import tools.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
public class RakutenSetup implements ApplicationRunner {

    private static final Logger LOGGER = LoggerFactory.getLogger(RakutenSetup.class);
    private static final int BATCH_SIZE = 20;
    private static final int MAX_NAME_LENGTH = 255;
    private static final int RESULTS_PER_PAGE = 30;

    private final SportRepository repository;
    private final WebClient client;
    private final String applicationId;
    private final String keyword;

    public RakutenSetup(SportRepository repository, WebClient.Builder clientBuilder,
            @Value("${rakuten.search-url}") String searchUrl,
            @Value("${rakuten.application-id}") String applicationId,
            @Value("${rakuten.keyword}") String keyword) {
        this.repository = repository;
        this.client = clientBuilder.baseUrl(searchUrl).build();
        this.applicationId = applicationId;
        this.keyword = keyword;
    }

    @Override
    public void run(ApplicationArguments arguments) {
        if (applicationId.isBlank()) {
            LOGGER.info("Rakuten import disabled: RAKUTEN_APPLICATION_ID is not set");
            return;
        }
        importSports().subscribe(new BatchSubscriber());
    }

    Flux<Sport> importSports() {
        return client.get().uri(builder -> builder
                        .queryParam("applicationId", applicationId)
                        .queryParam("keyword", keyword)
                        .queryParam("hits", RESULTS_PER_PAGE)
                        .build())
                .retrieve().bodyToMono(JsonNode.class)
                .flatMapMany(response -> {
                    JsonNode items = response.path("Items");
                    if (!items.isArray()) {
                        return Flux.error(new IllegalStateException("Rakuten response does not contain Items"));
                    }
                        return Flux.fromIterable(items)
                            .doOnRequest(amount -> LOGGER.info("request({})", amount))
                            .doOnNext(item -> LOGGER.info("onNext({})", item.path("Item").path("itemName").asText()))
                            .limitRate(BATCH_SIZE, 0);
                })
                .map(item -> item.path("Item").path("itemName").asText().trim())
                .filter(name -> !name.isEmpty() && name.length() <= MAX_NAME_LENGTH)
                .concatMap(name -> repository.save(new Sport(null, name))
                        .onErrorResume(DuplicateKeyException.class, exception -> Mono.empty()), 1);
    }

    static final class BatchSubscriber extends BaseSubscriber<Sport> {
        private int received;

        @Override
        protected void hookOnSubscribe(org.reactivestreams.Subscription subscription) {
            requestBatch();
        }

        @Override
        protected void hookOnNext(Sport sport) {
            received++;
            if (received == BATCH_SIZE) {
                received = 0;
                requestBatch();
            }
        }

        @Override
        protected void hookOnError(Throwable error) {
            LOGGER.error("Rakuten import failed", error);
        }

        private void requestBatch() {
            request(BATCH_SIZE);
        }
    }
}