package epam.reactprogramming;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.client.ClientResponse;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RakutenSetupTests {

    @Test
    void importsItemNamesAndSkipsDuplicates() {
        SportRepository repository = mock(SportRepository.class);
        when(repository.save(any(Sport.class))).thenAnswer(invocation -> {
            Sport sport = invocation.getArgument(0);
            return sport.name().equals("Tennis")
                    ? Mono.just(new Sport(1, sport.name()))
                    : Mono.error(new DuplicateKeyException("duplicate"));
        });
        String response = """
                {"Items":[{"Item":{"itemName":"Tennis"}},
                          {"Item":{"itemName":"Duplicate"}},
                          {"Item":{"itemName":" "}}]}
                """;
        RakutenSetup setup = setupWithResponse(repository, response);

        StepVerifier.create(setup.importSports())
                .expectNext(new Sport(1, "Tennis"))
                .verifyComplete();
    }

    @Test
    void rejectsMalformedResponses() {
        RakutenSetup setup = setupWithResponse(mock(SportRepository.class), "{}");
        StepVerifier.create(setup.importSports())
                .expectErrorMessage("Rakuten response does not contain Items")
                .verify();
    }

    @Test
    void requestsTwentyItemsAfterEachTwentyResults() {
        List<String> events = new ArrayList<>();
        Flux.range(1, 45)
                .map(number -> new Sport(number, "Sport " + number))
                .doOnRequest(amount -> events.add("request " + amount))
                .doOnNext(sport -> events.add("next " + sport.id()))
                .subscribe(new RakutenSetup.BatchSubscriber());

        assertThat(events).hasSize(48);
        assertThat(events.get(0)).isEqualTo("request 20");
        assertThat(events.get(20)).isEqualTo("next 20");
        assertThat(events.get(21)).isEqualTo("request 20");
        assertThat(events.get(41)).isEqualTo("next 40");
        assertThat(events.get(42)).isEqualTo("request 20");
        assertThat(events.get(47)).isEqualTo("next 45");
    }

    @Test
    void logsBatchDemandForTheImportedItemStream() {
        SportRepository repository = mock(SportRepository.class);
        when(repository.save(any(Sport.class))).thenAnswer(invocation -> Mono.just(invocation.getArgument(0)));
        String items = IntStream.rangeClosed(1, 45)
                .mapToObj(number -> "{\"Item\":{\"itemName\":\"Sport " + number + "\"}}")
                .collect(Collectors.joining(","));
        RakutenSetup setup = setupWithResponse(repository, "{\"Items\":[" + items + "]}");
        Logger logger = (Logger) LoggerFactory.getLogger(RakutenSetup.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            setup.importSports().subscribe(new RakutenSetup.BatchSubscriber());
            List<String> events = appender.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
            assertThat(events).hasSize(48);
            assertThat(events.get(0)).isEqualTo("request(20)");
            assertThat(events.get(20)).isEqualTo("onNext(Sport 20)");
            assertThat(events.get(21)).isEqualTo("request(20)");
            assertThat(events.get(41)).isEqualTo("onNext(Sport 40)");
            assertThat(events.get(42)).isEqualTo("request(20)");
            assertThat(events.get(47)).isEqualTo("onNext(Sport 45)");
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    private RakutenSetup setupWithResponse(SportRepository repository, String response) {
        WebClient.Builder client = WebClient.builder().exchangeFunction(request -> Mono.just(
                ClientResponse.create(HttpStatus.OK).header("Content-Type", MediaType.APPLICATION_JSON_VALUE)
                        .body(response).build()));
        return new RakutenSetup(repository, client, "https://example.test/search", "test-id", "sports");
    }
}