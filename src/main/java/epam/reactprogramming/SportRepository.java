package epam.reactprogramming;

import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import reactor.core.publisher.Flux;

public interface SportRepository extends ReactiveCrudRepository<Sport, Integer> {

    @Query("SELECT \"id\", \"name\" FROM \"sport\" WHERE LOWER(\"name\") LIKE '%' || LOWER(:name) || '%' ORDER BY \"id\"")
    Flux<Sport> searchByName(String name);
}